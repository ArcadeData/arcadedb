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
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper.NumericSignature;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.function.math.AbsFunction;
import com.arcadedb.function.math.IsNaNFunction;
import com.arcadedb.function.math.MathBinaryFunction;
import com.arcadedb.function.math.MathUnaryFunction;
import com.arcadedb.function.math.RoundFunction;
import com.arcadedb.function.math.SignFunction;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.text.LeftFunction;
import com.arcadedb.function.text.RightFunction;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.CypherSubstringFunction;
import com.arcadedb.query.opencypher.parser.FunctionValidator;
import com.arcadedb.query.opencypher.procedures.algo.AlgoAllSimplePaths;
import com.arcadedb.query.opencypher.procedures.algo.AlgoKShortestPaths;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for caller mistakes in a function or procedure argument: a value of the wrong type or outside its domain
 * given to the numeric family, the temporal constructors, point(), the truncate family and the path/algo procedures is a client
 * error (HTTP 400), never a bare CommandExecutionException, ClassCastException or NullPointerException (HTTP 500). It also holds
 * the follow-ups of that work: locale-independent name folding, functions known to the parser with no executor, parse-time
 * argument validation in every clause and arithmetic errors classified as client errors.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherFunctionArgumentValidationTest {
  /**
   * Regression test for issue #5794: a systematic function x invalid-input scan found four argument-validation
   * paths that still threw a bare {@link com.arcadedb.exception.CommandExecutionException}, which the HTTP layer
   * turns into a misleading 500 "internal server error" instead of a 400 client error. Every failure below is
   * determined entirely by the supplied query arguments and cannot succeed when retried unchanged, so it belongs
   * to the same class of client-caused failure fixed for the neighboring functions in issues #5484 (abs()), #5296
   * (left()/right()) and #5545 (arithmetic errors).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ClientErrorClassification extends TestHelper {

    // Regression: #5794
    @Test
    void rangeWithZeroStepIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN range(1, 5, 0) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("range()")
          .hasMessageContaining("zero");
    }

    // Regression: #5794
    @Test
    void dateWithAnInvalidStringIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN date('not-a-date') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("date()")
          .hasMessageContaining("not-a-date");
    }

    // Regression: #5794
    @Test
    void datetimeWithAnInvalidStringIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN datetime('not-a-date') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("datetime()")
          .hasMessageContaining("not-a-date");
    }

    // Regression: #5794
    @Test
    void pointWithANonNumericStringCoordinateIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN point({x: 'a', y: 1}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("point()")
          .hasMessageContaining("x");
    }

    // Regression: #5794
    @Test
    void pointWithANonNumericNonStringCoordinateIsAClientError() {
      // Same coerceCoordinate() guard, the other branch: a value that is neither a Number nor a numeric-looking
      // String (e.g. a boolean) must be reported the same way as the string case above.
      assertThatThrownBy(() -> consume("RETURN point({x: true, y: 1}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("point()")
          .hasMessageContaining("x");
    }

    // ===================== valid-input controls: confirm the fix does not disturb success paths =====================

    // Regression: #5794
    @Test
    void validInputsStillSucceed() {
      assertThat(single("RETURN range(1, 5, 1) AS r").toString()).contains("1", "5");
      assertThat(single("RETURN date('2026-08-03') AS r")).isNotNull();
      assertThat(single("RETURN datetime('2026-08-03T12:00:00Z') AS r")).isNotNull();
      assertThat(single("RETURN point({x: 1, y: 1}).x AS r")).isEqualTo(1.0d);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #5910: follow-up to #5794/#5909. That fix converted the four
   * argument-validation paths named in #5794's reproduction steps from a bare
   * {@link com.arcadedb.exception.CommandExecutionException} (HTTP 500) to {@link CommandSemanticException}
   * (HTTP 400). The same defect class was left in these sibling paths, outside #5794's named steps:
   * {@code localdatetime()}, {@code localtime()}, {@code time()}, the "expects a string, map, or temporal
   * argument" branch of {@code date()}/{@code datetime()} (distinct from the parse-failure branch already
   * fixed in #5909), and the remaining structural-validation branches of {@code point()}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TemporalAndPointConstructorArguments extends TestHelper {

    // Regression: #5910
    @Test
    void localdatetimeWithAnInvalidStringIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN localdatetime('not-a-date') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("localdatetime()")
          .hasMessageContaining("not-a-date");
    }

    // Regression: #5910
    @Test
    void localdatetimeWithAnUnsupportedArgumentTypeIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN localdatetime(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("localdatetime()")
          .hasMessageContaining("expects");
    }

    // Regression: #5910
    @Test
    void localtimeWithAnInvalidStringIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN localtime('not-a-time') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("localtime()")
          .hasMessageContaining("not-a-time");
    }

    // Regression: #5910
    @Test
    void localtimeWithAnUnsupportedArgumentTypeIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN localtime(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("localtime()")
          .hasMessageContaining("expects");
    }

    // Regression: #5910
    @Test
    void timeWithAnInvalidStringIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN time('not-a-time') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("time()")
          .hasMessageContaining("not-a-time");
    }

    // Regression: #5910
    @Test
    void timeWithAnUnsupportedArgumentTypeIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN time(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("time()")
          .hasMessageContaining("expects");
    }

    // Regression: #5910
    @Test
    void dateWithAnUnsupportedArgumentTypeIsAClientError() {
      // Distinct from the parse-failure branch already fixed for #5794/#5909: this exercises the
      // "expects a string, map, or temporal argument" branch, reached only when the argument is
      // not a String at all (so no parse is even attempted).
      assertThatThrownBy(() -> consume("RETURN date(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("date()")
          .hasMessageContaining("expects");
    }

    // Regression: #5910
    @Test
    void datetimeWithAnUnsupportedArgumentTypeIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN datetime(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("datetime()")
          .hasMessageContaining("expects");
    }

    // Regression: #5910
    @Test
    void pointWithANonMapArgumentIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN point('not-a-map') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("point()")
          .hasMessageContaining("map");
    }

    // Regression: #5910
    @Test
    void pointWithoutRecognizedCoordinateKeysIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN point({foo: 1}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("point()")
          .hasMessageContaining("x/y");
    }

    // Regression: #5910
    @Test
    void pointWithANonNumericSridIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN point({x: 1, y: 1, srid: 'abc'}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("point()")
          .hasMessageContaining("srid");
    }

    // ===================== valid-input controls: confirm the fix does not disturb success paths =====================

    // Regression: #5910
    @Test
    void validInputsStillSucceed() {
      assertThat(single("RETURN localdatetime('2026-08-03T12:00:00') AS r")).isNotNull();
      assertThat(single("RETURN localtime('12:00:00') AS r")).isNotNull();
      assertThat(single("RETURN time('12:00:00Z') AS r")).isNotNull();
      assertThat(single("RETURN date('2026-08-03') AS r")).isNotNull();
      assertThat(single("RETURN datetime('2026-08-03T12:00:00Z') AS r")).isNotNull();
      assertThat(single("RETURN point({x: 1, y: 1, srid: 4326}).srid AS r")).isEqualTo(4326);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #6638: the truncate family ({@code date.truncate()}, {@code time.truncate()},
   * {@code localtime.truncate()}, {@code datetime.truncate()}, {@code localdatetime.truncate()}) answered HTTP 500
   * via a bare {@link com.arcadedb.exception.CommandExecutionException} when the second argument was not a
   * compatible temporal value, instead of the client-facing {@link CommandSemanticException} (HTTP 400) that
   * sibling argument-validation paths already returned since #5794/#5909 and #5910.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TruncateFamilyArguments extends TestHelper {

    // Regression: #6638
    @Test
    void dateTruncateWithATimeValueIsAClientError() {
      // A TIME value has no DATE component: date.truncate() cannot truncate it.
      assertThatThrownBy(() -> consume("RETURN date.truncate('hour', time('12:31:14Z')) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("date.truncate()")
          .hasMessageContaining("date");
    }

    // Regression: #6638
    @Test
    void dateTruncateWithANonTemporalArgumentIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN date.truncate('year', 42) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("date.truncate()");
    }

    // Regression: #6638
    @Test
    void timeTruncateWithADateValueIsAClientError() {
      // A DATE value has no TIME component: time.truncate() cannot truncate it.
      assertThatThrownBy(() -> consume("RETURN time.truncate('hour', date('1984-10-11')) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("time.truncate()")
          .hasMessageContaining("time");
    }

    // Regression: #6638
    @Test
    void localTimeTruncateWithADateValueIsAClientError() {
      // A DATE value has no TIME component: localtime.truncate() cannot truncate it. (A DATETIME value IS
      // accepted here, its time-of-day extracted, the same way date.truncate() accepts a DATETIME/LOCALDATETIME
      // and extracts its date - see the "still succeeds" control below.)
      assertThatThrownBy(() -> consume("RETURN localtime.truncate('hour', date('1984-10-11')) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("localtime.truncate()")
          .hasMessageContaining("time");
    }

    // Regression: #6638
    @Test
    void dateTimeTruncateWithALocalTimeValueIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN datetime.truncate('hour', localtime('12:31:14')) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("datetime.truncate()");
    }

    // Regression: #6638
    @Test
    void localDateTimeTruncateWithANonTemporalArgumentIsAClientError() {
      assertThatThrownBy(() -> consume("RETURN localdatetime.truncate('hour', 42) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("localdatetime.truncate()");
    }

    // ===================== valid-input controls: confirm the fix does not disturb success paths =====================

    // Regression: #6638
    @Test
    void validInputsStillSucceed() {
      assertThat(single("RETURN date.truncate('year', date('1984-10-11')) AS r").toString()).isEqualTo("1984-01-01");
      assertThat(single("RETURN date.truncate('year', date('1984-10-11'), null) AS r")).isNull();
      assertThat(single("RETURN time.truncate('hour', time('12:31:14Z')) AS r")).isNotNull();
      assertThat(single("RETURN localtime.truncate('hour', localtime('12:31:14')) AS r")).isNotNull();
      assertThat(single("RETURN datetime.truncate('hour', datetime('1984-10-11T12:31:14Z')) AS r")).isNotNull();
      assertThat(single("RETURN localdatetime.truncate('hour', localdatetime('1984-10-11T12:31:14')) AS r")).isNotNull();
      // A DATETIME carries a time-of-day, so localtime.truncate() accepts it and extracts that component,
      // consistent with date.truncate() accepting a DATETIME/LOCALDATETIME and extracting its date.
      assertThat(single("RETURN localtime.truncate('hour', datetime('1984-10-11T12:31:14Z')) AS r").toString()).isEqualTo("12:00");
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #5484: {@code RETURN abs('hello')} reported the right message with the wrong class,
   * {@code CommandExecutionException}, which the HTTP layer turns into a 500 "internal server error". Handing a STRING to a
   * function declared as {@code abs(input :: INTEGER | FLOAT)} is the client's mistake, not an internal fault: Neo4j answers a
   * {@code Neo.ClientError.Statement.TypeError} and ArcadeDB must answer 400.
   *
   * <p>The whole numeric family is covered, not only {@code abs()}: every function that reaches a shared numeric-argument
   * check had the same defect. Same class of fix as issues #5476, #5477, #5294 and #5203.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class NumericFunctionArgument extends TestHelper {

    // ===================== the reproducer =====================

    // Regression: #5484
    @Test
    void absOfStringIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN abs('hello') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5484
    @Test
    void absOfBooleanIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN abs(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #5484
    @Test
    void absOfListIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN abs([1,2]) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("LIST");
    }

    // Regression: #5484
    @Test
    void absOfMapIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN abs({a: 1}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("MAP");
    }

    // Regression: #5484
    @Test
    void absOfStringPropertyIsRejectedAtRuntime() {
      // The type is known only while the query runs, so this exercises AbsFunction itself rather than the
      // statically-known-argument check in the validator.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a', age: 42})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) RETURN abs(n.name) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5484
    @Test
    void absOfNodeIsAClientTypeError() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a', age: 42})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) RETURN abs(n) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("abs()");
    }

    // Regression: #5484
    @Test
    void absOfStringLiteralFailsEvenWhenNoRowMatches() {
      // Neo4j rejects an out-of-domain literal before running the query, so it fails even where the function would
      // never be called.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE n.name = 'nobody' RETURN abs('hello') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()");
    }

    // ===================== the rest of the numeric family =====================

    // Regression: #5484
    @Test
    void everyUnaryNumericFunctionRejectsAStringArgument() {
      // ln() is included on purpose: it is an alias of log() but keeps its own name, so its message must say ln().
      for (final String function : new String[] { "ceil", "ceiling", "floor", "sqrt", "sign", "round", "isNaN", "exp", "log",
          "ln", "log10", "sin", "cos", "tan", "asin", "acos", "atan", "cot", "coth", "sinh", "cosh", "tanh", "degrees",
          "radians", "haversin" }) {
        assertThatThrownBy(() -> consume("RETURN " + function + "('hello') AS r"))
            .as("%s('hello')", function)
            .isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining(function + "()")
            .hasMessageContaining("STRING");
      }
    }

    // Regression: #5484
    @Test
    void binaryNumericFunctionRejectsAStringArgument() {
      assertThatThrownBy(() -> consume("RETURN atan2('hello', 1) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("atan2()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("RETURN atan2(1, true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("atan2()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #5484
    @Test
    void roundRejectsANonNumericPrecision() {
      assertThatThrownBy(() -> consume("RETURN round(3.14159, 'two') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("round()")
          .hasMessageContaining("STRING");
    }

    // Regression: #5484
    @Test
    void roundRejectsAnUnknownRoundingMode() {
      assertThatThrownBy(() -> consume("RETURN round(3.14159, 2, 'SIDEWAYS') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("round()")
          .hasMessageContaining("SIDEWAYS");
    }

    // Regression: #5484
    @Test
    void aListLiteralFailsEvenWhenNoRowMatches() {
      // A bracketed list is a ListExpression, not a literal holding a Collection, so it needs recognising on its own:
      // otherwise abs([1,2]) was only caught once a row reached the function.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE n.name = 'nobody' RETURN abs([1,2]) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs()")
          .hasMessageContaining("LIST");
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE n.name = 'nobody' RETURN round(3.14, 2, [1]) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("rounding mode");
    }

    // Regression: #5484
    @Test
    void multiArgumentNumericLiteralsFailEvenWhenNoRowMatches() {
      // The parse-time guarantee covers the binary and ternary members of the family, not only the unary ones: these
      // projections are never evaluated, so without the static check they used to succeed silently.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE n.name = 'nobody' RETURN atan2('hello', 1) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("atan2()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE n.name = 'nobody' RETURN round(3.14, 'two') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("round()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE n.name = 'nobody' RETURN round(3.14, 2, 'SIDEWAYS') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("round()")
          .hasMessageContaining("SIDEWAYS");
    }

    // Regression: #5484
    @Test
    void aMapLiteralIsNotARoundingModeEither() {
      // The numeric positions reject a map literal at parse time, so the mode position must too rather than deferring to
      // the runtime check.
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) WHERE false RETURN round(3.14, 2, {a: 1}) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("round()")
          .hasMessageContaining("rounding mode");
    }

    // Regression: #5484
    @Test
    void theRoundingModeOfRoundIsNotANumericArgument() {
      // round()'s third argument is a STRING, so the per-position check must not reject it as non-numeric.
      assertThat(single("RETURN round(3.14159, 2, 'FLOOR') AS r")).isEqualTo(3.14d);
      assertThat(single("RETURN round(3.14159, 2, 'CEILING') AS r")).isEqualTo(3.15d);
      // A null mode is not rejected as non-numeric either, which is what this test is about. What it answers was settled
      // separately by issue #5629: an explicitly written null propagates rather than selecting the HALF_UP default.
      assertThat(single("RETURN round(3.14159, 2, null) AS r")).isNull();
    }

    // ===================== the wrong number of arguments is a client error too =====================

    // Regression: #5484
    @Test
    void theWrongNumberOfArgumentsIsReportedAsSuch() {
      // The arity is the primary defect, so it must be reported before the single-argument type check gets a chance to
      // call a binary function handed one argument a type error.
      assertThatThrownBy(() -> consume("RETURN atan2('hello') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("atan2")
          .hasMessageContaining("2 arguments")
          .hasMessageNotContaining("Type mismatch");
      assertThatThrownBy(() -> consume("RETURN abs(1, 2) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs")
          .hasMessageContaining("1 argument");
      assertThatThrownBy(() -> consume("RETURN sqrt() AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("sqrt");
    }

    // Regression: #5484
    @Test
    void bothPathsWordAWrongArgumentCountIdentically() {
      // The parse-time check and the function's own guard describe the same mistake with the same sentence, so which one
      // happened to catch it is not observable.
      assertThatThrownBy(() -> consume("RETURN abs(1, 2) AS r"))
          .hasMessageContaining("Function 'abs' expects 1 argument but got 2");
      assertThatThrownBy(() -> new AbsFunction().execute(new Object[] { 1, 2 }, null))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Function 'abs' expects 1 argument but got 2");
    }

    // Regression: #5484
    @Test
    void roundChecksItsOtherArgumentsEvenWhenTheValueIsNull() {
      // The parse-time check looks at each argument independently, so the function must too: otherwise round(n.missing,
      // 'two') answered null while round(null, 'two') written as a literal was a type error.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) RETURN round(n.missing, 'two') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("round()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> consume("MATCH (n:Issue5484) RETURN round(n.missing, 2, 'SIDEWAYS') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("SIDEWAYS");
      // A well-formed call over a null value still propagates null rather than failing.
      assertThat(single("MATCH (n:Issue5484) RETURN round(n.missing, 2, 'FLOOR') AS r")).isNull();
    }

    // Regression: #5484
    @Test
    void theOptionalUnitOfDistanceIsStillAccepted() {
      // distance() takes an optional third argument; the arity check must not reject it (it was registered as 2-only).
      assertThat((Double) single("RETURN distance(point({latitude: 0, longitude: 0}), point({latitude: 0, longitude: 1}), 'km')"
          + " AS r")).isGreaterThan(0d);
    }

    // ===================== the parse-time list must not drift from the executors =====================

    // Regression: #5484
    @Test
    void everyNumericFunctionNameResolvesToANumericExecutorAndBack() {
      // The parse-time check reads NUMERIC_ARGUMENT_FUNCTIONS while the runtime check lives in the executor the factory
      // builds. This locks the two together: a numeric function added to one but not the other fails here.
      final CypherFunctionFactory factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());

      for (final Map.Entry<String, NumericSignature> entry : CypherFunctionHelper.NUMERIC_ARGUMENT_FUNCTIONS.entrySet()) {
        assertThat(entry.getKey()).as("map key must be the lower-case name the parser produces")
            .isEqualTo(entry.getValue().name().toLowerCase(Locale.ROOT));
        assertThat(isNumericExecutor(factory.getFunctionExecutor(entry.getKey())))
            .as("%s is declared numeric but its executor is not", entry.getKey()).isTrue();
      }

      for (final String name : FunctionValidator.getKnownFunctionNames()) {
        final StatelessFunction executor;
        try {
          executor = factory.getFunctionExecutor(name);
        } catch (final CommandExecutionException ignored) {
          // A name known to the parser with no executor behind it yet: nothing to keep in sync.
          continue;
        }
        if (isNumericExecutor(executor))
          assertThat(CypherFunctionHelper.NUMERIC_ARGUMENT_FUNCTIONS)
              .as("%s has a numeric executor but is missing from NUMERIC_ARGUMENT_FUNCTIONS", name).containsKey(name);
      }
    }

    // Regression: #5484
    @Test
    void theFunctionNameLookupDoesNotDependOnTheDefaultLocale() {
      // The map is keyed with Locale.ROOT while the parser lower-cases the name it read. Under a Turkish default locale
      // "ISNAN".toLowerCase() is "ısnan" with a dotless i, which matches neither the map nor the known-function registry:
      // a valid query would be rejected as calling an unknown function.
      final Locale previous = Locale.getDefault();
      try {
        Locale.setDefault(Locale.forLanguageTag("tr"));
        assertThat(single("RETURN ISNAN(1.0) AS r")).isEqualTo(false);
        assertThatThrownBy(() -> consume("RETURN ISNAN('hello') AS r"))
            .isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("STRING");
      } finally {
        Locale.setDefault(previous);
      }
    }

    private static boolean isNumericExecutor(final StatelessFunction executor) {
      // left()/right()/substring() (issue #6609) are numeric only from NumericSignature#startArg() onward - their
      // leading argument is the STRING being sliced - but still belong in NUMERIC_ARGUMENT_FUNCTIONS so their trailing
      // numeric arguments get the same parse-time guarantee as the rest of the family.
      return executor instanceof AbsFunction || executor instanceof MathUnaryFunction
          || executor instanceof MathBinaryFunction || executor instanceof SignFunction || executor instanceof IsNaNFunction
          || executor instanceof RoundFunction || executor instanceof LeftFunction || executor instanceof RightFunction
          || executor instanceof CypherSubstringFunction;
    }

    // Regression: #5484
    @Test
    void namespacedMathFunctionRejectsAStringArgument() {
      // math.* are ArcadeDB extensions but share the same contract: an argument outside the input domain is a client error,
      // not the NumberFormatException-driven 500 they used to answer. They do accept a numeric string, so an unparseable one
      // is worded as such rather than as a STRING-vs-number type mismatch.
      assertThatThrownBy(() -> consume("RETURN math.sigmoid('hello') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("math.sigmoid()")
          .hasMessageContaining("'hello'")
          .hasMessageNotContaining("Type mismatch");
      assertThatThrownBy(() -> consume("RETURN math.sigmoid(true) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("math.sigmoid()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #5484
    @Test
    void namespacedMathFunctionStillAcceptsANumericString() {
      assertThat((Double) single("RETURN math.sigmoid('0') AS r")).isEqualTo(0.5d);
    }

    // Regression: #5484
    @Test
    void anUnsupportedDistanceUnitIsAlreadyAClientError() {
      // distance()'s unit is validated by SQLFunctionGeoDistance with an IllegalArgumentException, which the HTTP layer
      // maps to 400 on its own. Asserted here so the widened arity cannot start hiding an internal error later.
      assertThatThrownBy(() -> consume("RETURN distance(point({latitude: 0, longitude: 0}),"
          + " point({latitude: 0, longitude: 1}), 'furlongs') AS r"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("furlongs");
    }

    // ===================== arguments that are still accepted =====================

    // Regression: #5484
    @Test
    void nullPropagationIsNotATypeError() {
      assertThat(single("RETURN abs(null) AS r")).isNull();
      assertThat(single("RETURN sqrt(null) AS r")).isNull();
      assertThat(single("RETURN sign(null) AS r")).isNull();
      assertThat(single("RETURN round(null) AS r")).isNull();
      assertThat(single("RETURN isNaN(null) AS r")).isNull();
      assertThat(single("RETURN atan2(null, 1) AS r")).isNull();
    }

    // Regression: #5484
    @Test
    void numericArgumentsStillWork() {
      assertThat(single("RETURN abs(-1) AS r")).isEqualTo(1L);
      assertThat(single("RETURN abs(-1.5) AS r")).isEqualTo(1.5d);
      assertThat(single("RETURN ceil(2.1) AS r")).isEqualTo(3.0d);
      assertThat(single("RETURN floor(2.9) AS r")).isEqualTo(2.0d);
      assertThat(single("RETURN sqrt(9) AS r")).isEqualTo(3.0d);
      assertThat(single("RETURN sign(-7) AS r")).isEqualTo(-1L);
      assertThat(single("RETURN round(3.14159, 2) AS r")).isEqualTo(3.14d);
      assertThat(single("RETURN round(3.14159, 2, 'FLOOR') AS r")).isEqualTo(3.14d);
      assertThat(single("RETURN isNaN(1.0) AS r")).isEqualTo(false);
      assertThat((Double) single("RETURN atan2(1, 1) AS r")).isCloseTo(Math.PI / 4, org.assertj.core.data.Offset.offset(1e-9));
    }

    // Regression: #5484
    @Test
    void numericPropertiesStillWork() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5484 {name: 'a', age: -42})"));
      assertThat(single("MATCH (n:Issue5484) RETURN abs(n.age) AS r")).isEqualTo(42L);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for #12847: caller mistakes in a function or procedure argument answered HTTP 500. They now raise one of the
   * two exception types the HTTP layer answers 400 ({@link InvalidArgumentException} or {@link IllegalArgumentException}), naming
   * the argument or the missing index. The required numeric arguments of {@code algo.kShortestPaths}, {@code algo.allSimplePaths}
   * and {@code path.expand} were read with the same unchecked cast as the {@code algo.randomWalk} one the issue reports, so they
   * are pinned here too. {@code trim(null, ...)} was already fixed by #12744 and is kept only as a guard for the issue's shape.
   */
  @Nested
  class FunctionArgumentMistakes extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE P");
        database.command("sql", "CREATE PROPERTY P.id INTEGER");
        database.command("sql", "CREATE PROPERTY P.name STRING");
        database.command("sql", "CREATE INDEX ON P (name) FULL_TEXT");
        database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
        database.command("sql", "CREATE EDGE TYPE K");
        database.command("sql", "CREATE PROPERTY K.x STRING");
        database.command("sql", "CREATE INDEX ON K (x) NOTUNIQUE");
        database.command("opencypher", "CREATE (a:P {id: 1, name: 'alpha'})-[:K {x: 'a'}]->(:P {id: 2, name: 'beta'})");
      });
    }

    // Regression: #12847
    @Test
    void trimWithANullModeAnswersNull() {
      try (final ResultSet rs = database.query("opencypher", "RETURN trim(null, 'P', 'x') AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).isNull();
      }
      try (final ResultSet rs = database.query("opencypher", "RETURN trim('xPx', 'P', 'x') AS v")) {
        assertThat(rs.next().<Object>getProperty("v")).isEqualTo("x");
      }
    }

    // Regression: #12847
    @Test
    void randomWalkRefusesANonNumberStepCount() {
      assertClientError("MATCH (n:P {id: 1}) CALL algo.randomWalk(n, 'x', 'K') YIELD * RETURN count(*)",
          "algo.randomWalk(): steps must be a number, got String");
      assertClientError("MATCH (n:P {id: 1}) CALL algo.randomWalk(n, [[1]], [null]) YIELD * RETURN count(*)",
          "algo.randomWalk(): steps must be a number");
      assertClientError("MATCH (n:P {id: 1}) CALL algo.randomWalk(n, null, 'K') YIELD * RETURN count(*)",
          "algo.randomWalk(): steps cannot be null");
    }

    // Regression: #12847
    @Test
    void pathProceduresRefuseANonNumberOrNullRequiredNumber() {
      assertClientError("MATCH (a:P {id: 1}), (b:P {id: 2}) CALL algo.kShortestPaths(a, b, 'x') YIELD * RETURN count(*)",
          "algo.kShortestPaths(): k must be a number, got String");
      assertClientError("MATCH (a:P {id: 1}), (b:P {id: 2}) CALL algo.kShortestPaths(a, b, null) YIELD * RETURN count(*)",
          "algo.kShortestPaths(): k cannot be null");
      assertClientError("MATCH (a:P {id: 1}), (b:P {id: 2}) CALL algo.allSimplePaths(a, b, 'K', [1]) YIELD * RETURN count(*)",
          "maxDepth must be a number, got ArrayList");
      assertClientError("MATCH (a:P {id: 1}), (b:P {id: 2}) CALL algo.allSimplePaths(a, b, 'K', null) YIELD * RETURN count(*)",
          "maxDepth cannot be null");
      assertClientError("MATCH (n:P {id: 1}) CALL path.expand(n, 'K>', '', 'x', 2) YIELD path RETURN count(*)",
          "path.expand(): minDepth must be a number, got String");
      assertClientError("MATCH (n:P {id: 1}) CALL path.expand(n, 'K>', '', 1, null) YIELD path RETURN count(*)",
          "path.expand(): maxDepth cannot be null");

      // the well-formed calls still answer
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:P {id: 1}), (b:P {id: 2}) CALL algo.kShortestPaths(a, b, 1, 'K') YIELD path RETURN count(*) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:P {id: 1}), (b:P {id: 2}) CALL algo.allSimplePaths(a, b, 'K', 3) YIELD path RETURN count(*) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:P {id: 1}) CALL path.expand(n, 'K>', '', 1, 2) YIELD path RETURN count(*) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
    }

    // Regression: #12847
    @Test
    void facetSearchValuesWithoutAColumnarIndexIsAClientError() {
      assertClientError("RETURN facet.searchValues('P', 'name', 'a', 5) AS v", "facet.searchValues: no COLUMNAR index on P.name");
      assertClientError("RETURN facet.searchValues('K', '', {}, 0) AS v", "facet.searchValues: no COLUMNAR index on K.");
    }

    // Regression: #12847
    @Test
    void fullTextQueryRelationshipsRefusesANullArgumentAndAWrongIndex() {
      assertClientError("CALL db.index.fulltext.queryRelationships('K[x]', null) YIELD * RETURN count(*)", "queryString cannot be null");
      assertClientError("CALL db.index.fulltext.queryRelationships(null, 'a') YIELD * RETURN count(*)", "indexName cannot be null");
      assertClientError("CALL db.index.fulltext.queryRelationships('P[id]', 'a') YIELD * RETURN count(*)",
          "Index 'P[id]' is not a full-text index");
    }

    // Regression: #12847
    @Test
    void fullTextSearchIndexOnAWrongIndexIsAClientError() {
      assertClientError("CALL fulltext.searchIndex('P[id]', 'alpha') YIELD * RETURN count(*)", "Index 'P[id]' is not a full-text index");
      try (final ResultSet rs = database.query("opencypher", "CALL fulltext.searchIndex('P[name]', 'alpha') YIELD * RETURN count(*) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
      }
    }

    private void assertClientError(final String cypher, final String message) {
      final Throwable error = catchThrowable(() -> {
        try (final ResultSet rs = database.query("opencypher", cypher)) {
          while (rs.hasNext())
            rs.next();
        }
      });
      assertThat(error).as(cypher).isNotNull();
      final Throwable invalidArgument = CauseChain.find(error, InvalidArgumentException.class);
      final Throwable clientError = invalidArgument != null ? invalidArgument : CauseChain.find(error, IllegalArgumentException.class);
      assertThat(clientError).as(cypher + " -> " + error).isNotNull();
      assertThat(clientError.getMessage()).as(cypher).contains(message);
    }
  }

  /**
   * Regression test for #12885: caller mistakes that answered HTTP 500. A string or a null in a numeric argument of
   * {@code path.expand} (and its {@code apoc.path.expand} alias), {@code algo.kShortestPaths} and {@code algo.allSimplePaths}
   * was cast unchecked into a {@code ClassCastException} or a {@code NullPointerException}; they now raise an
   * {@link IllegalArgumentException} naming the argument, which the HTTP layer answers 400. Temporal arithmetic and
   * {@code datetime.fromepoch} past the supported year range, the issue's second group, were already answered with an
   * {@link ArithmeticErrorException} keeping the {@code java.time} message (#12706, #12744): those cases only pin it.
   */
  @Nested
  class ArgumentAndTemporalRange extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE P");
        database.command("sql", "CREATE PROPERTY P.id INTEGER");
        database.command("sql", "CREATE PROPERTY P.d DATE");
        database.command("sql", "CREATE PROPERTY P.dt DATETIME");
        database.command("sql", "CREATE EDGE TYPE K");
        database.command("opencypher", "CREATE (:P {id: 1})-[:K]->(:P {id: 2})");
        database.command("sql", "UPDATE P SET d = ?, dt = ? WHERE id = 1", LocalDate.of(2020, 1, 1), LocalDateTime.of(2020, 1, 1, 0, 0));
      });
    }

    // Regression: #12885
    @Test
    void pathExpandRefusesANonNumberOrNullDepth() {
      for (final String procedure : new String[] { "path.expand", "apoc.path.expand" }) {
        assertIllegalArgument("MATCH (n:P {id: 1}) CALL " + procedure + "(n, 'K', null, 'x', 3) YIELD path RETURN count(*)",
            "minDepth must be a number, got String");
        assertIllegalArgument("MATCH (n:P {id: 1}) CALL " + procedure + "(n, 'K', null, null, 3) YIELD path RETURN count(*)",
            "minDepth cannot be null");
        assertIllegalArgument("MATCH (n:P {id: 1}) CALL " + procedure + "(n, 'K', null, 1, 'x') YIELD path RETURN count(*)",
            "maxDepth must be a number, got String");
        assertIllegalArgument("MATCH (n:P {id: 1}) CALL " + procedure + "(n, 'K', null, 1, null) YIELD path RETURN count(*)",
            "maxDepth cannot be null");
        assertCount("MATCH (n:P {id: 1}) CALL " + procedure + "(n, 'K>', null, 1, 3) YIELD path RETURN count(*) AS c", 1L);
      }
    }

    // Regression: #12885
    @Test
    void kShortestPathsRefusesANonNumberOrNullK() {
      assertIllegalArgument("MATCH (n:P {id: 1}), (m:P {id: 2}) CALL algo.kShortestPaths(n, m, 'x') YIELD path RETURN count(*)",
          AlgoKShortestPaths.NAME + "(): k must be a number, got String");
      assertIllegalArgument("MATCH (n:P {id: 1}), (m:P {id: 2}) CALL algo.kShortestPaths(n, m, null) YIELD path RETURN count(*)",
          AlgoKShortestPaths.NAME + "(): k cannot be null");
      assertCount("MATCH (n:P {id: 1}), (m:P {id: 2}) CALL algo.kShortestPaths(n, m, 2) YIELD path RETURN count(*) AS c", 1L);
    }

    // Regression: #12885
    @Test
    void allSimplePathsRefusesANonNumberOrNullMaxDepth() {
      assertIllegalArgument(
          "MATCH (n:P {id: 1}), (m:P {id: 2}) CALL algo.allSimplePaths(n, m, 'K', 'x') YIELD path RETURN count(*)",
          AlgoAllSimplePaths.NAME + "(): maxDepth must be a number, got String");
      assertIllegalArgument(
          "MATCH (n:P {id: 1}), (m:P {id: 2}) CALL algo.allSimplePaths(n, m, 'K', null) YIELD path RETURN count(*)",
          AlgoAllSimplePaths.NAME + "(): maxDepth cannot be null");
      assertCount("MATCH (n:P {id: 1}), (m:P {id: 2}) CALL algo.allSimplePaths(n, m, 'K', 3) YIELD path RETURN count(*) AS c", 1L);
    }

    // Regression: #12885
    @Test
    void temporalArithmeticPastTheYearRangeIsAnArithmeticError() {
      assertArithmeticError("RETURN date('+999999999-12-31') + duration({days: 1}) AS v");
      assertArithmeticError("RETURN duration({days: 1}) + date('+999999999-12-31') AS v");
      assertArithmeticError("RETURN date('-999999999-01-01') - duration({months: 1}) AS v");
      assertArithmeticError("RETURN datetime({year: 999999999, month: 12, day: 31}) + duration({years: 10}) AS v");
      assertArithmeticError("RETURN datetime({year: -999999999}) - duration({days: 1}) AS v");
      assertArithmeticError("RETURN localdatetime({year: -999999999}) - duration({years: 1}) AS v");
      assertArithmeticError("RETURN localdatetime({year: 999999999, month: 12, day: 31}) + duration({hours: 24}) AS v");
      // the values a DATE and a DATETIME property hand back, java.time.LocalDate and LocalDateTime
      assertArithmeticError("MATCH (n:P {id: 1}) RETURN n.d + duration({years: 999999999}) AS v");
      assertArithmeticError("MATCH (n:P {id: 1}) RETURN n.dt + duration({years: 999999999}) AS v");
      // a day count past a long, which java.time refuses with an ArithmeticException rather than a DateTimeException
      assertArithmeticError("RETURN date('2020-01-01') + duration({days: 9223372036854775807}) AS v");

      try (final ResultSet rs = database.query("opencypher",
          "RETURN date('2020-01-31') + duration({months: 1}) AS d, datetime('2020-01-01T00:00:00Z') - duration({days: 1}) AS dt")) {
        final var row = rs.next();
        assertThat(row.<CypherDate>getProperty("d").getValue()).isEqualTo(LocalDate.of(2020, 2, 29));
        assertThat(row.<CypherDateTime>getProperty("dt").getValue().toLocalDate()).isEqualTo(LocalDate.of(2019, 12, 31));
      }
    }

    // Regression: #12885
    @Test
    void fromEpochPastTheInstantRangeIsAnArithmeticError() {
      assertFromEpochError("RETURN datetime.fromepoch(9223372036854775807, 0) AS v", "datetime.fromepoch()",
          "Instant exceeds minimum or maximum instant");
      assertFromEpochError("RETURN datetime.fromepoch(-9223372036854775807, 0) AS v", "datetime.fromepoch()",
          "Instant exceeds minimum or maximum instant");
      // the nanoseconds carried into the seconds overflow a long
      assertFromEpochError("RETURN datetime.fromepoch(9223372036854775807, 2000000000) AS v", "datetime.fromepoch()", "overflow");

      try (final ResultSet rs = database.query("opencypher",
          "RETURN datetime.fromepoch(0, 0) AS a, datetime.fromepochmillis(9223372036854775807) AS b")) {
        final var row = rs.next();
        assertThat(row.<CypherDateTime>getProperty("a").getValue().toLocalDate()).isEqualTo(LocalDate.of(1970, 1, 1));
        assertThat(row.<CypherDateTime>getProperty("b").getValue().getYear()).isEqualTo(292278994);
      }
    }

    private void assertCount(final String cypher, final long expected) {
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).as(cypher).isEqualTo(expected);
      }
    }

    private void assertIllegalArgument(final String cypher, final String message) {
      final Throwable error = run(cypher);
      final IllegalArgumentException clientError = CauseChain.find(error, IllegalArgumentException.class);
      assertThat(clientError).as(cypher + " -> " + error).isNotNull();
      assertThat(clientError.getMessage()).as(cypher).contains(message);
    }

    private void assertArithmeticError(final String cypher) {
      final Throwable error = run(cypher);
      final ArithmeticErrorException clientError = CauseChain.find(error, ArithmeticErrorException.class);
      assertThat(clientError).as(cypher + " -> " + error).isNotNull();
      assertThat(clientError.getMessage()).as(cypher).startsWith("Temporal overflow: ");
    }

    private void assertFromEpochError(final String cypher, final String prefix, final String message) {
      final Throwable error = run(cypher);
      final ArithmeticErrorException clientError = CauseChain.find(error, ArithmeticErrorException.class);
      assertThat(clientError).as(cypher + " -> " + error).isNotNull();
      assertThat(clientError.getMessage()).as(cypher).startsWith(prefix).contains(message);
    }

    private Throwable run(final String cypher) {
      final Throwable error = catchThrowable(() -> {
        try (final ResultSet rs = database.query("opencypher", cypher)) {
          while (rs.hasNext())
            rs.next();
        }
      });
      assertThat(error).as(cypher).isNotNull();
      return error;
    }
  }

  /**
   * Regression tests for issue #5602, the five follow-ups left by #5484.
   *
   * <ol>
   *   <li>The argument-count guard could not reach the functions that go through {@code SQLFunctionBridge} - covered by
   *       {@code CypherFunctionArityRegistryTest}, which now compares every registered name instead of none.</li>
   *   <li>Procedure names, variable names and type keywords were folded with the default locale, so a name containing
   *       {@code I} misresolved under a Turkish default exactly as {@code ISNAN} had.</li>
   *   <li>{@code charAt}, {@code charLength} and {@code isNormalized} were registered as known to the parser with no
   *       executor behind them, so a call parsed and then failed with "Unknown function".</li>
   *   <li>Parse-time argument validation walked {@code RETURN} and {@code WITH} only, so the same bad call was rejected
   *       before the query ran or not depending on which clause it sat in.</li>
   *   <li>An arithmetic error - integer overflow, division by zero - was reported as a plain
   *       {@code CommandExecutionException}, which HTTP turns into a 500 although the values are the caller's.</li>
   * </ol>
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class FunctionValidationFollowUps extends TestHelper {

    private static final String TYPE = "Issue5602";

    /** 'a' followed by U+0301 COMBINING ACUTE ACCENT: the NFD form of 'a with acute'. */
    private static final String NFD = "a\u0301";
    /** U+00E1 LATIN SMALL LETTER A WITH ACUTE, a single code point: the NFC form of the same character. */
    private static final String NFC = "\u00e1";

    @Override
    protected void beginTest() {
      database.transaction(() -> database.getSchema().createVertexType(TYPE));
    }

    // ===================== 2. locale-independent name resolution =====================

    // Regression: #5602
    @Test
    void aProcedureNameResolvesUnderATurkishDefaultLocale() {
      // "DB.RELATIONSHIPTYPES".toLowerCase() is "db.relatıonshıptypes" with dotless i's under a Turkish default,
      // matching neither the built-in switch nor the registry, so the call would be reported as an unknown procedure.
      withDefaultLocale(Locale.forLanguageTag("tr"), () -> {
        assertThatCode(() -> consume("CALL DB.RELATIONSHIPTYPES()")).doesNotThrowAnyException();
        assertThatCode(() -> consume("CALL DB.SCHEMA.VISUALIZATION()")).doesNotThrowAnyException();
        assertThatCode(() -> consume("CALL db.labels()")).doesNotThrowAnyException();
      });
    }

    // Regression: #5602
    @Test
    void aVariableNameWithAnIResolvesUnderATurkishDefaultLocale() {
      withDefaultLocale(Locale.forLanguageTag("tr"), () -> {
        assertThat(single("WITH 1 AS ID RETURN ID AS r")).isEqualTo(1L);
        assertThat(single("UNWIND [1, 2] AS Item WITH Item WHERE Item > 1 RETURN Item AS r")).isEqualTo(2L);
      });
    }

    // Regression: #5602
    @Test
    void aTypePredicateResolvesUnderATurkishDefaultLocale() {
      // The type name is upper-cased before being matched; under a Turkish default "integer" upper-cases to "İNTEGER".
      withDefaultLocale(Locale.forLanguageTag("tr"), () -> {
        assertThat(single("RETURN 1 IS :: INTEGER AS r")).isEqualTo(true);
        assertThat(single("RETURN 'x' IS :: INTEGER AS r")).isEqualTo(false);
      });
    }

    // That no class of the code base folds case with the default locale is held by NoDefaultLocaleCaseConversionCensusTest, and that
    // every AST expression type is walked or declared a leaf by CypherExpressionWalkerCensusTest (census module, #11288)

    // Regression: #5602
    @Test
    void anExplainPrefixIsRecognisedUnderATurkishDefaultLocale() {
      // The engine upper-cases the whole query text to spot the EXPLAIN / PROFILE prefix; "explain" would become
      // "EXPLAİN" under a Turkish default and the prefix would go unrecognised.
      withDefaultLocale(Locale.forLanguageTag("tr"),
          () -> assertThatCode(() -> consume("explain RETURN 1 AS r")).doesNotThrowAnyException());
    }

    // ===================== 3. registered-but-unimplemented functions =====================

    // Regression: #5602
    @Test
    void charLengthIsAnAliasOfCharacterLength() {
      assertThat(single("RETURN charLength('hello') AS r")).isEqualTo(5L);
      assertThat(single("RETURN char_length('hello') AS r")).isEqualTo(5L);
      assertThat(single("RETURN character_length('hello') AS r")).isEqualTo(5L);
    }

    // Regression: #5602
    @Test
    void isNormalizedAnswersWhetherAStringIsAlreadyInTheGivenForm() {
      assertThat(single("RETURN isNormalized('" + NFD + "') AS r")).isEqualTo(false);
      assertThat(single("RETURN isNormalized('" + NFD + "', 'NFD') AS r")).isEqualTo(true);
      assertThat(single("RETURN isNormalized('" + NFC + "') AS r")).isEqualTo(true);
      // The pair is consistent: whatever normalize() produces is normalized.
      assertThat(single("RETURN isNormalized(normalize('" + NFD + "')) AS r")).isEqualTo(true);
      // Cypher null semantics: a null input propagates rather than answering false.
      assertThat(single("RETURN isNormalized(null) AS r")).isNull();
    }

    // Regression: #5602
    @Test
    void isNormalizedRejectsAnUnknownNormalFormAsAClientError() {
      assertThatThrownBy(() -> consume("RETURN isNormalized('x', 'NFQ') AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("NFQ")
          .hasMessageContaining("NFC, NFD, NFKC, NFKD");
    }

    // Regression: #5602
    @Test
    void isNormalizedRejectsANonStringAsAClientError() {
      assertThatThrownBy(() -> consume("RETURN isNormalized(42) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("isNormalized")
          .hasMessageContaining("STRING");
    }

    // Regression: #5602
    @Test
    void normalizeRejectsANonStringTheSameWayItsCounterpartDoes() {
      // The pair has to agree on its input domain, not only on the form names: normalize() used to toString() whatever
      // arrived, so normalize(123) answered '123' instead of raising the type error Neo4j raises.
      assertThatThrownBy(() -> consume("RETURN normalize(42) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("normalize")
          .hasMessageContaining("STRING");
      // Null still propagates, in both.
      assertThat(single("RETURN normalize(null) AS r")).isNull();
      assertThat(single("RETURN normalize('" + NFD + "') AS r")).isEqualTo(NFC);
    }

    // Regression: #5602
    @Test
    void aBridgedFunctionEnforcesItsOwnArityAtRuntime() {
      // distance() reaches a SQL function through SQLFunctionBridge, which now runs the same runtime guard every
      // other executor does, from the bounds the wrapped function declares (2-3).
      assertThatThrownBy(() -> consume("RETURN distance(point({latitude: 0, longitude: 0})) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("distance")
          .hasMessageContaining("2-3 arguments");
    }

    // Regression: #5602
    @Test
    void charAtIsRejectedUpFrontInsteadOfFailingAtExecution() {
      // It named no function in ArcadeDB and names none in Neo4j either, so the honest answer is the ordinary
      // unknown-function error at parse time rather than a late "Unknown function" from the executor lookup.
      assertThatThrownBy(() -> consume("RETURN charAt('abc', 1) AS r"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Unknown function")
          .hasMessageContaining("charAt");
    }

    // Regression: #5602
    @Test
    void everyNameTheParserAcceptsHasAnExecutor() {
      // The condition item 3 was about, asserted directly: the parser must never declare a name valid that execution
      // then rejects.
      final CypherFunctionFactory factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
      for (final String name : FunctionValidator.getKnownFunctionNames()) {
        final StatelessFunction executor;
        try {
          executor = factory.getFunctionExecutor(name);
        } catch (final Exception e) {
          throw new AssertionError(name + " is accepted by the parser but has no executor", e);
        }
        assertThat(executor).as("%s", name).isNotNull();
      }
    }

    // ===================== 4. parse-time validation outside RETURN / WITH =====================

    // Regression: #5602
    @Test
    void aBadArgumentInWhereIsRejectedBeforeTheQueryRuns() {
      // The type is empty, so nothing would ever call abs(). Rejected all the same, as in a RETURN and as Neo4j does -
      // the clause an expression sits in has no bearing on whether the call is valid.
      assertThatThrownBy(() -> run("MATCH (n:" + TYPE + ") WHERE abs('x') > 0 RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("abs")
          .hasMessageContaining("INTEGER");
    }

    // Regression: #5602
    @Test
    void aBadArgumentIsRejectedInEveryClauseThatCanHoldOne() {
      for (final String query : new String[] { //
          "MATCH (n:" + TYPE + ") WHERE abs('x') > 0 RETURN n", //
          "UNWIND range(abs('x'), 3) AS i RETURN i", //
          "MATCH (n:" + TYPE + ") SET n.v = abs('x')", //
          "CREATE (n:" + TYPE + " {v: abs('x')})", //
          "MERGE (n:" + TYPE + " {v: abs('x')})", //
          "MATCH (n:" + TYPE + ") FOREACH (x IN [1] | SET n.v = abs('x'))", //
          "MATCH (n:" + TYPE + " {v: abs('x')}) RETURN n", //
          "MATCH (n:" + TYPE + ") WITH n WHERE abs('x') > 0 RETURN n", //
          "MATCH (n:" + TYPE + ") WITH n LIMIT abs('x') RETURN n", //
          "MATCH (n:" + TYPE + ") RETURN CASE WHEN true THEN abs('x') ELSE 0 END AS r", //
          "MATCH (n:" + TYPE + ") RETURN {v: abs('x')} AS r" }) {
        assertThatThrownBy(() -> run(query)).as("%s", query)
            .isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("abs");
      }
    }

    // Regression: #5602
    /**
     * Asserted through EXPLAIN, which parses and plans without executing, so a rejection here can only have come from
     * the parse-time walk. The plain form of these queries would pass either way: SKIP/LIMIT are evaluated even when
     * the match yields no row, so the function's own runtime guard catches them regardless - which is exactly why
     * asserting the parse-time guarantee needs a query that never runs.
     * <p>
     * The top-level SKIP/LIMIT hang off the statement rather than off a clause entry, so they are reached by a
     * different walk from the WITH ones, and were the last place where the same call was judged differently depending
     * on where it sat.
     */
    @Test
    void skipAndLimitAreValidatedAtParseTimeWhereverTheySit() {
      for (final String query : new String[] { //
          "EXPLAIN MATCH (n:" + TYPE + ") RETURN n LIMIT abs('x')", //
          "EXPLAIN MATCH (n:" + TYPE + ") RETURN n SKIP abs('x') LIMIT 1", //
          "EXPLAIN MATCH (n:" + TYPE + ") WITH n LIMIT abs('x') RETURN n", //
          "EXPLAIN MATCH (n:" + TYPE + ") WHERE abs('x') > 0 RETURN n" }) {
        assertThatThrownBy(() -> consume(query)).as("%s", query)
            .isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("abs");
      }
    }

    // Regression: #5602
    @Test
    void theWrongArgumentCountIsAlsoRejectedOutsideReturn() {
      assertThatThrownBy(() -> run("MATCH (n:" + TYPE + ") WHERE substring('abc', 1, 2, 3) = 'x' RETURN n"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("substring")
          .hasMessageContaining("2-3 arguments");
    }

    // Regression: #5602
    @Test
    void anUnknownFunctionIsRejectedOutsideReturn() {
      assertThatThrownBy(() -> run("MATCH (n:" + TYPE + ") WHERE bogus5602(n) = 1 RETURN n"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("bogus5602");
    }

    // Regression: #5602
    @Test
    void theWiderWalkStillAcceptsValidCallsInEveryClause() {
      // The point of the widening is to reject earlier, not to reject more: a correct call must survive it wherever it
      // appears.
      database.transaction(() -> database.command("opencypher", "CREATE (:" + TYPE + " {name: 'a', v: abs(-3)})"));

      assertThat(single("MATCH (n:" + TYPE + ") WHERE abs(n.v) > 2 RETURN count(n) AS r")).isEqualTo(1L);
      assertThat(single("UNWIND range(1, abs(-3)) AS i RETURN count(i) AS r")).isEqualTo(3L);
      assertThat(single("MATCH (n:" + TYPE + " {name: toString('a')}) RETURN count(n) AS r")).isEqualTo(1L);
      assertThat(single("MATCH (n:" + TYPE + ") RETURN n.name AS r ORDER BY toUpper(n.name)")).isEqualTo("a");

      database.transaction(() -> database.command("opencypher", "MATCH (n:" + TYPE + ") SET n.v = abs(-9)"));
      assertThat(single("MATCH (n:" + TYPE + ") RETURN n.v AS r")).isEqualTo(9L);
    }

    // ===================== 5. arithmetic errors are the caller's, not the server's =====================

    // Regression: #5602
    @Test
    void integerOverflowIsAnArithmeticError() {
      for (final String query : new String[] { //
          "RETURN abs(-9223372036854775808) AS r", //
          "RETURN 9223372036854775807 + 1 AS r", //
          "RETURN -9223372036854775808 - 1 AS r", //
          "RETURN 9223372036854775807 * 2 AS r", //
          "RETURN -9223372036854775808 / -1 AS r" }) {
        assertThatThrownBy(() -> consume(query)).as("%s", query)
            .isInstanceOf(ArithmeticErrorException.class)
            .hasMessageContaining("overflow");
      }
    }

    // Regression: #5602
    @Test
    void divisionByZeroIsAnArithmeticError() {
      assertThatThrownBy(() -> consume("RETURN 1 / 0 AS r"))
          .isInstanceOf(ArithmeticErrorException.class)
          .hasMessage("/ by zero");
      assertThatThrownBy(() -> consume("RETURN 1 % 0 AS r"))
          .isInstanceOf(ArithmeticErrorException.class)
          .hasMessage("% by zero");
      assertThatThrownBy(() -> consume("RETURN duration('P1D') / 0 AS r"))
          .isInstanceOf(ArithmeticErrorException.class)
          .hasMessageContaining("zero");
    }

    // Regression: #5602
    @Test
    void anArithmeticErrorIsStillACommandExecutionException() {
      // #5164 and #5494 settled the class embedded code catches; the new type refines the classification for the wire
      // layers without breaking that.
      assertThatThrownBy(() -> consume("RETURN 1 / 0 AS r")).isInstanceOf(CommandExecutionException.class);
    }

    // Regression: #5602
    @Test
    void floatingPointOverflowStaysIeee754() {
      // Only integer arithmetic raises: a float overflow is Infinity in Cypher, as in Neo4j, and must not start failing
      // now that overflow has its own exception type.
      assertThat(single("RETURN 1.0e308 * 10 AS r")).isEqualTo(Double.POSITIVE_INFINITY);
      assertThat(single("RETURN 1.0 / 0.0 AS r")).isEqualTo(Double.POSITIVE_INFINITY);
    }

    // ===================== helpers =====================

    private static void withDefaultLocale(final Locale locale, final Runnable body) {
      final Locale previous = Locale.getDefault();
      try {
        Locale.setDefault(locale);
        body.run();
      } finally {
        Locale.setDefault(previous);
      }
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as("%s returned no row", query).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }

    /**
     * Runs a statement that may write, so the parse-time rejection is exercised on the same path a client would use.
     */
    private void run(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }
}
