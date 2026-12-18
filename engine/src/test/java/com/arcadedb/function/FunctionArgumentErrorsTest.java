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
package com.arcadedb.function;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.text.TrimFunction;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression tests for a function called with an argument the caller got wrong: it is refused as a client error (VALIDATION or
 * ARITHMETIC), never as a server fault, in SQL and openCypher alike; a null among edge type names is skipped, a null temporal
 * value or mode answers null, and the value of a refused argument is not echoed back in full.
 */
class FunctionArgumentErrorsTest extends TestHelper {
  /*
   * Regression tests for #11589: functions given an argument of the wrong kind, or a null where they need a value, leaked a raw
   * JDK exception ({@code NullPointerException}, {@code ClassCastException}, {@code DateTimeParseException}), which the HTTP
   * API answers with 500. A wrong argument is the caller's mistake: it is now refused as a {@link ErrorCategory#VALIDATION}
   * error, which the API answers with 400, or answered the way the function answers a null.
   */
  private void createEdgeTypesEAndF() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE E");
    database.command("sql", "CREATE EDGE TYPE F");
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:V {id: 1})-[:E]->(b:V {id: 2}), (a)-[:F]->(:V {id: 3})"));
  }

  // Regression: #11589
  @Test
  void aNullAmongTheEdgeTypesIsIgnored() {
    createEdgeTypesEAndF();
    assertThat(ids("SELECT expand(out('E', null)) FROM V WHERE id = 1")).containsExactly(2);
    assertThat(ids("SELECT expand(in('E', null)) FROM V WHERE id = 2")).containsExactly(1);
    assertThat(ids("SELECT expand(both('E', null)) FROM V WHERE id = 1")).containsExactly(2);
    assertThat(count("SELECT expand(outE('E', null)) FROM V WHERE id = 1")).isEqualTo(1L);
  }

  // Regression: #11589
  @Test
  void aNullBetweenTwoEdgeTypesKeepsBoth() {
    createEdgeTypesEAndF();
    assertThat(ids("SELECT expand(out('E', null, 'F')) FROM V WHERE id = 1")).containsExactlyInAnyOrder(2, 3);
    assertThat(ids("SELECT expand(out(null, 'E', null, 'F', null)) FROM V WHERE id = 1")).containsExactlyInAnyOrder(2, 3);
  }

  // Regression: #11589
  @Test
  void wrongArgumentsAreRefusedAsValidationErrors() {
    createEdgeTypesEAndF();
    final String[][] statements = {
        { "sql", "SELECT geo.lineString(1) AS v FROM V WHERE id = 1" },
        { "sql", "SELECT geo.polygon(@rid) AS v FROM V WHERE id = 1" },
        { "sql", "SELECT ts.rate(1, 'abc') AS v FROM V WHERE id = 1" },
        { "sql", "SELECT ts.last(1, 'x') AS v FROM V WHERE id = 1" },
        { "opencypher", "MATCH (n:V {id: 1}) RETURN date.fields('abc') AS v" } };
    for (final String[] statement : statements) {
      final Throwable thrown = catchThrowable(() -> {
        try (final ResultSet rs = database.query(statement[0], statement[1])) {
          while (rs.hasNext())
            rs.next();
        }
      });
      assertThat(thrown).as(statement[1]).isNotNull();
      assertThat(ErrorCategory.of(thrown)).as("%s: %s", statement[1], thrown).isEqualTo(ErrorCategory.VALIDATION);
    }
  }

  // Regression: #11589
  @Test
  void timeTruncateOfANullIsNull() {
    createEdgeTypesEAndF();
    try (final ResultSet rs = database.query("opencypher", "RETURN time.truncate(null, time('12:30')) AS a, "
        + "time.truncate('hour', null) AS b")) {
      final var row = rs.next();
      assertThat(row.<Object>getProperty("a")).isNull();
      assertThat(row.<Object>getProperty("b")).isNull();
    }
  }

  // Regression: #11589
  @Test
  void siblingTruncatesOfANullAreNull() {
    createEdgeTypesEAndF();
    try (final ResultSet rs = database.query("opencypher",
        "RETURN localtime.truncate(null, localtime('12:30')) AS a, localtime.truncate('hour', null) AS b, "
            + "date.truncate(null, date('2020-05-06')) AS c, date.truncate('month', null) AS d, "
            + "datetime.truncate(null, datetime('2020-05-06T12:30:00Z')) AS e, datetime.truncate('day', null) AS f, "
            + "localdatetime.truncate(null, localdatetime('2020-05-06T12:30:00')) AS g, localdatetime.truncate('day', null) AS h")) {
      final var row = rs.next();
      for (final String name : new String[] { "a", "b", "c", "d", "e", "f", "g", "h" })
        assertThat(row.<Object>getProperty(name)).as(name).isNull();
    }
  }

  private List<Integer> ids(final String query) {
    final List<Integer> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        out.add(rs.next().<Number>getProperty("id").intValue());
    }
    return out;
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.stream().count();
    }
  }

  /*
   * Issue #11589: SQL and openCypher functions given an argument of the wrong kind, or a null where they need a value, failed as
   * a server fault (HTTP 500) - some with a raw {@code NullPointerException}, {@code ClassCastException} or
   * {@code DateTimeParseException}, the others with a {@code CommandExecutionException} whose message already said the argument
   * was wrong. The wrong argument is the caller's mistake.
   * <p>
   * The census calls every function of both registries - the authority the statements resolve against, not a list of names -
   * with every combination of argument kinds up to two arguments, and asserts that no call fails as a {@link ErrorCategory#SERVER}
   * fault, the category every wire protocol answers as an internal error.
   */
  private static final String[] SQL_ARGUMENTS    = { "null", "1", "1.5", "'abc'", "''", "[1, 2]", "{\"a\": 1}", "@this" };

  private static final String[] CYPHER_ARGUMENTS = { "null", "1", "1.5", "'abc'", "''", "[1, 2]", "{a: 1}", "n" };

  private void createSingleEdge() {
    database.command("opencypher", "CREATE (:V {id: 1})-[:E]->(:V {id: 2})");
  }

  // Regression: #11589
  @Test
  void theReportedStatementsAreClientErrors() {
    createSingleEdge();
    for (final String sql : List.of("SELECT out('E', null) AS v FROM V WHERE id = 1", "SELECT outE('E', null) AS v FROM V WHERE id = 1",
        "SELECT in('E', null) AS v FROM V WHERE id = 2", "SELECT both('E', null) AS v FROM V WHERE id = 1",
        "SELECT intersect(@this) AS v FROM V WHERE id = 1", "SELECT geo.lineString(1) AS v FROM V WHERE id = 1",
        "SELECT geo.polygon(@rid) AS v FROM V WHERE id = 1", "SELECT ts.rate(1, 'abc') AS v FROM V WHERE id = 1",
        "SELECT ts.last(1, 'x') AS v FROM V WHERE id = 1", "SELECT duration(1, '') AS v FROM V WHERE id = 1",
        "SELECT cypherrid('a', 'b') AS v FROM V WHERE id = 1", "SELECT fulltext.searchIndexMore('x', 1, 2, 3) AS v FROM V WHERE id = 1"))
      assertThat(failureOf("sql", sql)).as(sql).doesNotStartWith("SERVER");

    for (final String cypher : List.of("MATCH (n:V {id: 1}) RETURN time.truncate(null, true) AS v",
        "MATCH (n:V {id: 1}) RETURN date.fields('abc') AS v", "MATCH (n:V {id: 1}) RETURN duration(1) AS v",
        "MATCH (n:V {id: 1}) RETURN duration.between(n, date()) AS v", "MATCH (n:V {id: 1}) RETURN duration.inDays(1, 2) AS v",
        "MATCH (n:V {id: 1}) RETURN toIntegerList(1) AS v", "MATCH (n:V {id: 1}) RETURN toStringList('a') AS v",
        "MATCH (n:V {id: 1}) RETURN point.distance(1, 2) AS v", "MATCH (n:V {id: 1}) RETURN percentileCont(n.id, 1.5) AS v",
        "MATCH (n:V {id: 1}) RETURN format(1, 'yyyy') AS v"))
      assertThat(failureOf("opencypher", cypher)).as(cypher).doesNotStartWith("SERVER");
  }

  // Regression: #11589
  @Test
  void aNullEdgeTypeNamesNoTypeAndIsSkipped() {
    createSingleEdge();
    // a lone null already meant every type: a null among names is skipped, so out('E', null) is out('E')
    for (final String function : List.of("out", "outE", "both", "bothE"))
      assertThat(countCensus("SELECT " + function + "('E', null) AS v FROM V WHERE id = 1")).as(function)
          .isEqualTo(countCensus("SELECT " + function + "('E') AS v FROM V WHERE id = 1")).isEqualTo(1);
    assertThat(countCensus("SELECT in('E', null) AS v FROM V WHERE id = 2")).isEqualTo(1);
    assertThat(countCensus("SELECT out(null, null) AS v FROM V WHERE id = 1")).isEqualTo(1);
    assertThat(countCensus("SELECT out('Missing', null) AS v FROM V WHERE id = 1")).isZero();
  }

  // Regression: #11589
  @Test
  void aPatternFieldTheValueLacksANullTemporalAndANullSourceAreHandled() {
    createSingleEdge();
    // a pattern naming a field the value does not carry: UnsupportedTemporalTypeException reached the client as a 500
    assertThat(failureOf("opencypher", "RETURN format(date('2026-01-02'), 'HH') AS v")).startsWith("VALIDATION InvalidArgumentException");
    assertThat(failureOf("opencypher", "RETURN format(date('2026-01-02'), 'yyyy') AS v")).isEqualTo("OK");

    // a null temporal value is a null answer, as a null unit is, on every truncate function
    for (final String function : List.of("date", "localtime", "time", "localdatetime", "datetime"))
      try (final ResultSet rs = database.query("opencypher", "RETURN " + function + ".truncate('day', null) AS v")) {
        assertThat((Object) rs.next().getProperty("v")).as(function).isNull();
      }

    // a null field name or source RID inside the list is the caller's mistake, not a NullPointerException
    for (final String sql : List.of("SELECT fulltext.searchFieldsMore([null], [#1:0]) AS v FROM V WHERE id = 1",
        "SELECT fulltext.searchFieldsMore(['id'], [null]) AS v FROM V WHERE id = 1",
        "SELECT fulltext.searchIndexMore('x', [null]) AS v FROM V WHERE id = 1"))
      assertThat(failureOf("sql", sql)).as(sql).startsWith("VALIDATION InvalidArgumentException");
  }

  // Regression: #11589
  @Test
  void aLargeArgumentIsNotEchoedBackInFull() {
    createSingleEdge();
    // the caller's value is quoted in the message, capped: a whole document handed to a parser must not come back in full
    final String large = "x".repeat(100_000);
    for (final String[] statement : new String[][] { { "opencypher", "RETURN convert.fromJsonList($v) AS v" },
        { "opencypher", "RETURN convert.fromJsonMap($v) AS v" }, { "opencypher", "RETURN date.fields($v) AS v" },
        { "sql", "SELECT ts.rate(1, :v) AS v" }, { "sql", "SELECT duration(1, :v) AS v" } }) {
      try (final ResultSet rs = database.command(statement[0], statement[1], Map.of("v", large))) {
        rs.next().toJSON();
        throw new AssertionError(statement[1] + " accepted the argument");
      } catch (final InvalidArgumentException e) {
        assertThat(e.getMessage().length()).as(statement[1]).isLessThan(1_000);
        assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION);
      }
    }
  }

  // Regression: #11589
  @Test
  void noSqlFunctionFailsAsAServerFaultForAWrongArgument() {
    createSingleEdge();
    // the built-ins, not a function another test of the JVM registered on the shared factory and left behind
    final DefaultSQLFunctionFactory factory = ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory();
    final Set<String> names = new TreeSet<>();
    for (final String name : factory.getBuiltInFunctionNames())
      if (factory.isBuiltIn(name))
        names.add(name);
    assertThat(names).as("the census must reach the SQL function registry").contains("out", "geo.linestring", "ts.rate");

    final List<String> offenders = new ArrayList<>();
    for (final String name : names)
      for (final String args : argumentLists(SQL_ARGUMENTS)) {
        final String sql = "SELECT " + name + "(" + args + ") AS v FROM V WHERE id = 1";
        final String failure = failureOf("sql", sql);
        if (failure.startsWith("SERVER"))
          offenders.add(sql + " -> " + failure);
      }
    assertThat(offenders).as("SQL function calls failing as a server fault for an argument the caller got wrong").isEmpty();
  }

  // Regression: #11589
  @Test
  void noCypherFunctionFailsAsAServerFaultForAWrongArgument() {
    createSingleEdge();
    final Set<String> names = new TreeSet<>(CypherBuiltinFunctions.getNames());
    for (final String name : CypherFunctionRegistry.getFunctionNames())
      if (CypherFunctionRegistry.isBuiltInOrUnregistered(name))
        names.add(name);
    assertThat(names).as("the census must reach the openCypher built-ins and the function registry").contains("tointegerlist",
        "duration.between", "date.fields");

    final List<String> offenders = new ArrayList<>();
    for (final String name : names)
      for (final String args : argumentLists(CYPHER_ARGUMENTS)) {
        final String cypher = "MATCH (n:V {id: 1}) RETURN " + name + "(" + args + ") AS v";
        final String failure = failureOf("opencypher", cypher);
        if (failure.startsWith("SERVER"))
          offenders.add(cypher + " -> " + failure);
      }
    assertThat(offenders).as("openCypher function calls failing as a server fault for an argument the caller got wrong").isEmpty();
  }

  /** The number of items of the single row's {@code v}. */
  private long countCensus(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final Object value = rs.next().getProperty("v");
      long n = 0;
      for (final Object ignored : (Iterable<?>) value)
        ++n;
      return n;
    }
  }

  /** No argument, every kind alone, every pair of kinds. */
  private static List<String> argumentLists(final String[] kinds) {
    final List<String> lists = new ArrayList<>();
    lists.add("");
    for (final String first : kinds) {
      lists.add(first);
      for (final String second : kinds)
        lists.add(first + ", " + second);
    }
    return lists;
  }

  /** "OK" when the statement ran, otherwise the category of its failure followed by the exception. */
  private String failureOf(final String language, final String statement) {
    try (final ResultSet rs = database.command(language, statement)) {
      while (rs.hasNext())
        rs.next().toJSON();
      return "OK";
    } catch (final Throwable e) {
      if (database.isTransactionActive())
        database.rollback();
      return ErrorCategory.of(e) + " " + e.getClass().getSimpleName() + ": " + e.getMessage();
    }
  }

  /*
   * Regression for #12744: values outside the census of #11589 reached the client as a raw JDK or library exception (HTTP 500).
   */
  // Regression: #12744
  @Test
  void aBadValueIsAClientErrorNotAServerFault() {
    // the exact category, not only "not SERVER": a regex or a shape the caller got wrong is VALIDATION, an instant past the
    // java.time range is ARITHMETIC, as the date + duration range errors of #12706 are
    for (final Object[] statement : new Object[][] {
        { "opencypher", "RETURN text.regexReplace('abc', 'b', '$2') AS v", ErrorCategory.VALIDATION },
        { "sql", "SELECT text.regexReplace('abc', 'b', '$2') AS v", ErrorCategory.VALIDATION },
        { "opencypher", "RETURN text.regexReplace('abc', 'b', 'x$') AS v", ErrorCategory.VALIDATION },
        { "opencypher", "RETURN datetime.fromepoch(9223372036854775807, 1) AS v", ErrorCategory.ARITHMETIC },
        { "opencypher", "RETURN datetime.fromepoch(9223372036854775807, -1) AS v", ErrorCategory.ARITHMETIC },
        { "opencypher", "RETURN datetime.fromepoch(-9223372036854775808, 0) AS v", ErrorCategory.ARITHMETIC },
        { "sql", "SELECT circle(-1, -1, -1) AS v", ErrorCategory.VALIDATION },
        { "sql", "SELECT circle(200, 0, 1) AS v", ErrorCategory.VALIDATION },
        { "sql", "SELECT rectangle(200, 0, 201, 1) AS v", ErrorCategory.VALIDATION },
        { "sql", "SELECT rectangle(0, 100, 1, 0) AS v", ErrorCategory.VALIDATION } }) {
      final String language = (String) statement[0];
      final String text = (String) statement[1];
      final Throwable failure = failureOfRaw(language, text);
      assertThat(failure).as(text).isNotNull();
      assertThat(ErrorCategory.of(failure)).as(text + " -> " + failure).isEqualTo(statement[2]);
    }
  }

  // Regression: #12744
  @Test
  void aNullModeOrValueAnswersNull() {
    // null in, null out, as the other arguments of the same functions already do
    assertThat(single("opencypher", "RETURN trim(null, 'x', 'abc') AS v")).isNull();
    assertThat(single("opencypher", "RETURN btrim(null, 'x', 'abc') AS v")).isNull();
    assertThat(single("opencypher", "RETURN date.add(1000, null, 'ms') AS v")).isNull();
    // openCypher trim()/btrim() resolve to CypherTrimFunction; the TrimFunction it reuses the strip helpers of answers the same
    assertThat(new TrimFunction().execute(new Object[] { null, "x", "abc" }, null)).isNull();
    assertThat(single("sql", "SELECT date.add(1000, null, 'ms') AS v")).isNull();
  }

  // Regression: #12744
  @Test
  void theValuesInsideTheRangeStillAnswer() {
    assertThat(single("opencypher", "RETURN text.regexReplace('abc', '(b)', '[$1]') AS v")).isEqualTo("a[b]c");
    assertThat(single("opencypher", "RETURN trim('LEADING', 'x', 'xxabcxx') AS v")).isEqualTo("abcxx");
    assertThat(single("opencypher", "RETURN date.add(1000, 5, 'ms') AS v")).isEqualTo(1005L);
    assertThat(single("opencypher", "RETURN datetime.fromepoch(0, 1500000000).epochMillis AS v")).isEqualTo(1500L);
    assertThat(single("sql", "SELECT circle(10, 20, 5) AS v")).isNotNull();
    // the try/catch around the shape factory keeps the Y ordering rectangle() already applied: a top-left and a bottom-right
    // corner (the larger Y first) is the same rectangle as the lower-left and upper-right one
    assertThat(single("sql", "SELECT rectangle(-1, 1, 1, -1) AS v")).isNotNull();
    assertThat(String.valueOf(single("sql", "SELECT rectangle(-1, 1, 1, -1) AS v")))
        .isEqualTo(String.valueOf(single("sql", "SELECT rectangle(-1, -1, 1, 1) AS v")));
  }

  private Object single(final String language, final String statement) {
    try (final ResultSet rs = database.command(language, statement)) {
      return rs.next().getProperty("v");
    }
  }

  private Throwable failureOfRaw(final String language, final String statement) {
    try (final ResultSet rs = database.command(language, statement)) {
      while (rs.hasNext())
        rs.next().toJSON();
      return null;
    } catch (final Throwable e) {
      if (database.isTransactionActive())
        database.rollback();
      return e;
    }
  }

  /*
   * A function handed a stored value of a type it does not accept is refused as a {@link TypeMismatchException}
   * (Bolt: TypeError, as in Neo4j), not as a {@code CommandSemanticException} (Bolt: SemanticError). The value is only known once
   * the query runs; the refusal stays a client error and null still propagates.
   */

  private void createItem() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Item {i: 3, s: 'ab', b: true, l: [1, 2]})").close());
  }

  // Regression: #13859
  @Test
  void numberFunctionsRefuseAStringOrAList() {
    createItem();
    for (final String expression : new String[] { "abs(n.s)", "abs(n.l)", "sqrt(n.s)", "sign(n.s)", "floor(n.s)", "round(n.l)" })
      assertTypeMismatch(expression);
  }

  // Regression: #13859
  @Test
  void textFunctionsRefuseANumberOrAList() {
    createItem();
    for (final String expression : new String[] { "toLower(n.i)", "upper(n.l)", "trim(n.i)", "substring(n.i, 0, 1)", "left(n.i, 1)",
        "split(n.i, ',')", "replace(n.i, 'a', 'b')", "char_length(n.i)" })
      assertTypeMismatch(expression);
  }

  // Regression: #13859
  @Test
  void listAndSizeFunctionsRefuseAScalar() {
    createItem();
    for (final String expression : new String[] { "size(n.i)", "size(n.b)", "reverse(n.i)", "head(n.i)", "last(n.i)", "range(1, n.s)",
        "isEmpty(n.i)" })
      assertTypeMismatch(expression);
  }

  // Regression: #13859
  @Test
  void aNullAndAValueOfTheRightTypeStillAnswer() {
    createItem();
    assertThat(value("size(n.missing)")).isNull();
    assertThat(value("abs(n.missing)")).isNull();
    assertThat(((Number) value("size(n.l)")).longValue()).isEqualTo(2L);
    assertThat(((Number) value("size(n.s)")).longValue()).isEqualTo(2L);
    assertThat(value("toLower(n.s)")).isEqualTo("ab");
    assertThat(((Number) value("abs(n.i)")).longValue()).isEqualTo(3L);
  }

  private void assertTypeMismatch(final String expression) {
    assertThatThrownBy(() -> value(expression)).as(expression).isInstanceOf(TypeMismatchException.class);
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Item) RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
