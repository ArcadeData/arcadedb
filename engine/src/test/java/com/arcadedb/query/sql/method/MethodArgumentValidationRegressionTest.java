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
package com.arcadedb.query.sql.method;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SQLMethod;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #5885: calling one of the 19 listed SQL methods with too few arguments, or with more than the
 * declared maximum, used to either surface a raw JDK exception or be silently accepted, because
 * {@link com.arcadedb.query.sql.parser.MethodCall} never called {@link SQLMethod#checkArity} before invoking the
 * method - even though {@link AbstractSQLMethod} already stored the correct {@code minParams}/{@code maxParams} for
 * every one of them (only {@code ifempty} had them wrong).
 * <p>
 * Driven off the declared bounds themselves (not a hand-picked argument count per method), so a method whose
 * declaration regresses stays covered.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class MethodArgumentValidationRegressionTest extends TestHelper {

  /**
   * The 19 methods #5885 found affected, called against a plain string receiver.
   */
  @ParameterizedTest
  @ValueSource(strings = { //
      "append", "asdate", "asdatetime", "charat", "convert", "field", "format", "ifempty", "include", //
      "indexof", "lastindexof", "left", "prefix", "replace", "right", "split", "substring", "trimprefix", //
      "trimsuffix" })
  void tooFewArgumentsIsAValidationErrorNotARawException(final String methodName) {
    final SQLMethod method = methodInstance(methodName);
    final int minParams = method.getMinParams();
    if (minParams == 0)
      return; // nothing to under-supply

    final String query = "SELECT 'abc'." + methodName + "(" + placeholders(minParams - 1) + ") AS r";
    assertThatThrownBy(() -> consume(query)) //
        .as("%s called with %d (< %d required) arguments", methodName, minParams - 1, minParams) //
        .isInstanceOf(CommandSemanticException.class) //
        .hasMessageContaining(methodName);
  }

  @ParameterizedTest
  @ValueSource(strings = { //
      "append", "asdate", "asdatetime", "charat", "convert", "field", "format", "ifempty", "include", //
      "indexof", "lastindexof", "left", "prefix", "replace", "right", "split", "substring", "trimprefix", //
      "trimsuffix" })
  void tooManyArgumentsIsAValidationError(final String methodName) {
    final SQLMethod method = methodInstance(methodName);
    final int maxParams = method.getMaxParams();
    if (maxParams < 0 || maxParams == Integer.MAX_VALUE)
      return; // variadic: no upper bound to exceed

    final String query = "SELECT 'abc'." + methodName + "(" + placeholders(maxParams + 1) + ") AS r";
    assertThatThrownBy(() -> consume(query)) //
        .as("%s called with %d (> %d allowed) arguments", methodName, maxParams + 1, maxParams) //
        .isInstanceOf(CommandSemanticException.class) //
        .hasMessageContaining(methodName);
  }

  @Test
  void ifEmptyDeclaresExactlyOneRequiredParameter() {
    // The one method in the 19 whose declared bounds (not just their enforcement) were wrong: super(NAME) defaulted
    // to (0, 0), while execute() unconditionally reads params[0].
    final SQLMethod ifEmpty = methodInstance("ifempty");
    assertThat(ifEmpty.getMinParams()).isEqualTo(1);
    assertThat(ifEmpty.getMaxParams()).isEqualTo(1);
  }

  @Test
  void leftWithANegativeLengthReturnsEmptyRatherThanThrowing() {
    assertThatCode(() -> assertThat(single("SELECT 'abcdef'.left(-3) AS r")).isEqualTo("")) //
        .doesNotThrowAnyException();
  }

  @Test
  void rightWithANegativeOffsetReturnsEmptyRatherThanThrowing() {
    assertThatCode(() -> assertThat(single("SELECT 'abcdef'.right(-3) AS r")).isEqualTo("")) //
        .doesNotThrowAnyException();
  }

  @Test
  void charAtWithANegativeOrOutOfRangeIndexReturnsNullRatherThanThrowing() {
    assertThatCode(() -> assertThat(single("SELECT 'abcdef'.charat(-1) AS r")).isNull()) //
        .doesNotThrowAnyException();
    assertThatCode(() -> assertThat(single("SELECT 'abcdef'.charat(99) AS r")).isNull()) //
        .doesNotThrowAnyException();
  }

  private static SQLMethod methodInstance(final String name) {
    return DefaultSQLMethodFactory.getInstance().createMethod(name);
  }

  private static String placeholders(final int count) {
    final StringBuilder sb = new StringBuilder();
    for (int i = 0; i < count; i++) {
      if (i > 0)
        sb.append(", ");
      sb.append("'x'");
    }
    return sb.toString();
  }

  private Object single(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      assertThat(rs.hasNext()).isTrue();
      return rs.next().getProperty("r");
    }
  }

  private void consume(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  /*
   * Issue #12020: a SQL METHOD ({@code value.method(args)}) given an argument it is not defined for failed as a server fault (HTTP
   * 500, Postgres XX000, gRPC INTERNAL, ...): {@code format} cast its time zone argument, and a bare {@code %} broke the format
   * string, {@code precision} and {@code hash} refused a unit or algorithm with an error the classifier did not know, and
   * {@code asJson}/{@code toJson} let a JSON parse error out, which only HTTP answered as the caller's mistake. Issue #11589 fixed
   * the same defect for both FUNCTION registries, and its census never ranged over the method registry.
   * <p>
   * This census is the sibling of {@code FunctionArgumentErrorsTest} over the method authority: every built-in method of
   * {@link DefaultSQLMethodFactory}, on every receiver kind, with every combination of argument kinds up to two arguments, and no
   * call may fail as a {@link ErrorCategory#SERVER} fault.
   */
  private static final String[] ARGUMENTS = { "null", "1", "1.5", "'abc'", "''", "'%'", "[1, 2]", "{\"a\": 1}", "@this", "d" };

  private static final String[] RECEIVERS = { "(null)", "(1)", "(1.5)", "('abc')", "('')", "([1, 2])", "({\"a\": 1})", "@this", "d",
      "name", "ds" };

  private void createMethodArgumentData() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.d DATETIME");
    // ds: a list of datetimes, the receiver format() renders element by element
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET name = 'n', d = '2026-11-15 10:00:00'");
      database.command("sql", "UPDATE Doc SET ds = [d]");
    });
  }

  // Regression: #12020
  @Test
  void theReportedStatementsAreClientErrors() {
    createMethodArgumentData();
    for (final String sql : List.of("SELECT d.format('yyyy-MM-dd', 5) AS v FROM Doc", "SELECT name.format('%s', 5) AS v FROM Doc",
        "SELECT ds.format('yyyy-MM-dd', 5) AS v FROM Doc", "SELECT ('abc').format('%') AS v FROM Doc",
        "SELECT d.format('yyyy-MM-dd', 'Not/AZone') AS v FROM Doc",
        "SELECT d.format('yyyy-MM-dd', '+99:00') AS v FROM Doc", "SELECT ('abc').precision(1) AS v FROM Doc",
        "SELECT d.precision('lightyear') AS v FROM Doc", "SELECT ('abc').hash(1) AS v FROM Doc",
        "SELECT ('abc').hash('NOPE-256') AS v FROM Doc", "SELECT ('abc').asJson() AS v FROM Doc",
        "SELECT ('abc').toJson() AS v FROM Doc"))
      assertThat(failureOf(sql)).as(sql).startsWith("VALIDATION");
  }

  // Regression: #12020
  /** The well-typed calls still answer, so only the caller's wrong argument fails. */
  @Test
  void theWellTypedCallsStillAnswer() {
    createMethodArgumentData();
    assertThat(value("SELECT d.format('yyyy-MM-dd', 'UTC') AS v FROM Doc")).isEqualTo("2026-11-15");
    assertThat(value("SELECT d.format('yyyy-MM-dd') AS v FROM Doc")).isEqualTo("2026-11-15");
    assertThat(value("SELECT ('abc').format('%s!') AS v FROM Doc")).isEqualTo("abc!");
    // an empty pattern formats to an empty text; it used to fail with a StringIndexOutOfBoundsException
    assertThat(value("SELECT ('abc').format('') AS v FROM Doc")).isEqualTo("");
    // so did a lone quote, read as the start of a quoted field name
    assertThat(value("SELECT ('abc').format('\\'') AS v FROM Doc")).isEqualTo("'");
    assertThat(value("SELECT ('abc').hash('SHA-256') AS v FROM Doc")).isNotNull();
    assertThat(value("SELECT ('{\"a\": 1}').asJson().a AS v FROM Doc")).isEqualTo(1);
    assertThat(value("SELECT d.precision('second') AS v FROM Doc")).isNotNull();
  }

  // Regression: #12020
  @Test
  void noSqlMethodFailsAsAServerFaultForAWrongArgument() {
    createMethodArgumentData();
    // the built-ins, not a method another test of the JVM registered on the shared factory and left behind
    final DefaultSQLMethodFactory factory = ((SQLQueryEngine) database.getQueryEngine("sql")).getMethodFactory();
    final Set<String> names = new TreeSet<>();
    for (final String name : factory.getBuiltInMethodNames())
      if (factory.isBuiltIn(name))
        names.add(name);
    assertThat(names).as("the census must reach the SQL method registry").contains("format", "precision", "hash", "asjson",
        "tojson");

    final List<String> argumentLists = argumentLists();
    final List<String> offenders = new ArrayList<>();
    for (final String name : names)
      for (final String receiver : RECEIVERS)
        for (final String args : argumentLists) {
          final String sql = "SELECT " + receiver + "." + name + "(" + args + ") AS v FROM Doc";
          final String failure = failureOf(sql);
          if (failure.startsWith("SERVER"))
            offenders.add(sql + " -> " + failure);
        }
    assertThat(offenders).as("SQL method calls failing as a server fault for an argument the caller got wrong").isEmpty();
  }

  /** No argument, every kind alone, every pair of kinds. */
  private static List<String> argumentLists() {
    final List<String> lists = new ArrayList<>();
    lists.add("");
    for (final String first : ARGUMENTS) {
      lists.add(first);
      for (final String second : ARGUMENTS)
        lists.add(first + ", " + second);
    }
    return lists;
  }

  private Object value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("v");
    }
  }

  /** "OK" when the statement ran, otherwise the category of its failure followed by the exception. */
  private String failureOf(final String sql) {
    try (final ResultSet rs = database.command("sql", sql)) {
      while (rs.hasNext())
        rs.next().toJSON();
      return "OK";
    } catch (final Throwable e) {
      if (database.isTransactionActive())
        database.rollback();
      return ErrorCategory.of(e) + " " + e.getClass().getSimpleName() + ": " + e.getMessage();
    }
  }
}
