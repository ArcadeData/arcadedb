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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the constant side of a SQL comparison: a literal or a parameter on the left answers what it answers
 * on the right, a string compared with a DATETIME or a DATE is converted once per execution, and a call over constants is
 * evaluated once per execution unless its answer may change from one record to the next.
 */
class ComparisonConstantOperandTest extends TestHelper {
  /*
   * Regression for #12921: a comparison of a typed property with a literal or a parameter answered differently with the
   * literal on the left. {@code d = '2024-06-01 12:00:00'} converted the string to the DATETIME of {@code d}, while
   * {@code '2024-06-01 12:00:00' = d} compared the date-time with the string as text; {@code p = true} and {@code true = p},
   * {@code p < '10'} and {@code '10' > p} disagreed on an INTEGER the same way. The form with the property on the left is the
   * reference: {@code lit op p} must answer the rows {@code p op' lit} answers, {@code op'} being {@code op} mirrored.
   */
  private static final String[] PROPERTIES = { "i INTEGER", "l LONG", "dbl DOUBLE", "dec DECIMAL", "s STRING", "b BOOLEAN", "d DATE",
      "dt DATETIME", "dtm DATETIME_MICROS", "dtn DATETIME_NANOS" };

  /** The literal as written in the statement and the same value bound as a parameter. */
  private static final Object[][] LITERALS = { { "5", 5 }, { "1.5", 1.5 }, { "'10'", "10" }, { "'a'", "a" }, { "true", true },
      { "'2024-01-01'", "2024-01-01" }, { "'2024-01-01 00:00:00'", "2024-01-01 00:00:00" },
      { "'2024-06-01 12:00:00'", "2024-06-01 12:00:00" } };

  /** Each operator and its mirror: {@code a op b} is {@code b mirror a}. */
  private static final String[][] OPERATORS = { { "=", "=" }, { "<>", "<>" }, { "<", ">" }, { "<=", ">=" }, { ">", "<" },
      { ">=", "<=" } };

  private void createReversedComparisonData() {
    database.transaction(() -> {
      for (final String typeName : new String[] { "Plain", "Indexed" }) {
        database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
        database.command("sql", "CREATE PROPERTY " + typeName + ".id INTEGER");
        for (final String property : PROPERTIES) {
          database.command("sql", "CREATE PROPERTY " + typeName + "." + property);
          if (typeName.equals("Indexed"))
            database.command("sql", "CREATE INDEX ON " + typeName + " (" + property.split(" ")[0] + ") NOTUNIQUE");
        }
        insert(typeName, 1, 1, 1.5, "1", true, LocalDate.of(2023, 12, 31), LocalDateTime.of(2023, 12, 31, 23, 59, 59));
        insert(typeName, 2, 5, 5.0, "5", false, LocalDate.of(2024, 1, 1), LocalDateTime.of(2024, 1, 1, 0, 0));
        insert(typeName, 3, -3, -3.0, "a", true, LocalDate.of(2024, 6, 1), LocalDateTime.of(2024, 6, 1, 12, 0));
        insert(typeName, 4, 10, 10.0, "10", false, LocalDate.of(2024, 6, 2), LocalDateTime.of(2024, 6, 1, 12, 0, 1));
        insert(typeName, 5, 0, 0.0, "", false, LocalDate.of(1970, 1, 1), LocalDateTime.of(1970, 1, 1, 0, 0));
        database.newDocument(typeName).set("id", 6).save();
      }
    });
  }

  private void insert(final String typeName, final int id, final int number, final double decimal, final String string,
      final boolean bool, final LocalDate date, final LocalDateTime dateTime) {
    final MutableDocument doc = database.newDocument(typeName).set("id", id);
    doc.set("i", number).set("l", (long) number).set("dbl", decimal).set("dec", new BigDecimal(Double.toString(decimal)));
    doc.set("s", string).set("b", bool).set("d", date).set("dt", dateTime).set("dtm", dateTime).set("dtn", dateTime);
    doc.save();
  }

  // Regression: #12921
  /**
   * The reference is the property-on-the-left form answered by a scan (type {@code Plain}). The type {@code Indexed} holds the same
   * rows with an index on every property, which the reversed form does not use, so it checks that the scan the planner falls back to
   * answers the same. The reference is not read from {@code Indexed}: an index range lookup answers a few of these cells differently
   * from the scan of the same statement ({@code dt > '10'}, {@code dec > true}), which is not a matter of operand order.
   */
  @Test
  void literalOnTheLeftAnswersLikeTheLiteralOnTheRight() {
    createReversedComparisonData();
    final List<String> mismatches = new ArrayList<>();
    int compared = 0;
    for (final String property : PROPERTIES) {
      final String p = property.split(" ")[0];
      for (final Object[] literal : LITERALS)
        for (final String[] operator : OPERATORS) {
          final Map<String, Object> params = Map.of("v", literal[1]);
          final String reference = rows("SELECT id FROM Plain WHERE " + p + " " + operator[0] + " " + literal[0], null);
          final String referenceParam = rows("SELECT id FROM Plain WHERE " + p + " " + operator[0] + " :v", params);
          for (final String typeName : new String[] { "Plain", "Indexed" }) {
            final String reversed = rows("SELECT id FROM " + typeName + " WHERE " + literal[0] + " " + operator[1] + " " + p, null);
            if (!reference.equals(reversed))
              mismatches.add(typeName + ": " + p + " " + operator[0] + " " + literal[0] + " -> " + reference + " but " + literal[0] + " "
                  + operator[1] + " " + p + " -> " + reversed);

            final String reversedParam = rows("SELECT id FROM " + typeName + " WHERE :v " + operator[1] + " " + p, params);
            if (!referenceParam.equals(reversedParam))
              mismatches.add(typeName + ": " + p + " " + operator[0] + " :v(" + literal[1] + ") -> " + referenceParam + " but :v "
                  + operator[1] + " " + p + " -> " + reversedParam);
            compared += 2;
          }
        }
    }

    assertThat(compared).isEqualTo(2 * PROPERTIES.length * LITERALS.length * OPERATORS.length * 2);
    assertThat(mismatches).as("comparisons whose operand-reversed form answers other rows").isEmpty();
  }

  // Regression: #12921
  @Test
  void reportedDateTimeCases() {
    createReversedComparisonData();
    for (final String typeName : new String[] { "Plain", "Indexed" }) {
      assertThat(rows("SELECT id FROM " + typeName + " WHERE '2024-06-01 12:00:00' = dt", null)).isEqualTo("[3]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE '2024-01-01 00:00:00' < dt", null)).isEqualTo("[3, 4]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE '2024-01-01 00:00:00' >= dt", null)).isEqualTo("[1, 2, 5]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE :p = dt", Map.of("p", "2024-06-01 12:00:00"))).isEqualTo("[3]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE true = i", null)).isEqualTo(rows("SELECT id FROM " + typeName + " WHERE i = true", null));
      assertThat(rows("SELECT id FROM " + typeName + " WHERE '10' > i", null)).isEqualTo("[1, 2, 3, 5]");
    }
  }

  // Regression: #12921
  /**
   * The mirror is taken for whatever is on the right of a literal, not only a declared property: a schemaless property holds the
   * class it was written with and a function call answers a value of its own, and both convert the literal as they do on the left.
   */
  @Test
  void literalOnTheLeftOfASchemalessPropertyOrAFunctionCall() {
    createReversedComparisonData();
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Loose");
      database.newDocument("Loose").set("id", 1).set("x", 1).save();
      database.newDocument("Loose").set("id", 2).set("x", 5).save();
      database.newDocument("Loose").set("id", 3).set("x", -3).save();
      database.newDocument("Loose").set("id", 4).set("x", 10).save();
      database.newDocument("Loose").set("id", 5).set("x", 0).save();
    });

    for (final String[] operator : OPERATORS)
      for (final String value : new String[] { "x", "abs(x)", "x + 0" }) {
        assertThat(rows("SELECT id FROM Loose WHERE '10' " + operator[1] + " " + value, null))
            .as("'10' %s %s", operator[1], value)
            .isEqualTo(rows("SELECT id FROM Loose WHERE " + value + " " + operator[0] + " '10'", null));
        assertThat(rows("SELECT id FROM Loose WHERE :v " + operator[1] + " " + value, Map.of("v", "10")))
            .as(":v %s %s", operator[1], value)
            .isEqualTo(rows("SELECT id FROM Loose WHERE " + value + " " + operator[0] + " :v", Map.of("v", "10")));
      }

    // compared as numbers, not as text: "5" sorts after "10"
    assertThat(rows("SELECT id FROM Loose WHERE '10' > x", null)).isEqualTo("[1, 2, 3, 5]");
    assertThat(rows("SELECT id FROM Loose WHERE '10' > abs(x)", null)).isEqualTo("[1, 2, 3, 5]");
  }

  // Regression: #12921
  /**
   * {@code <=>} is equality that tests the null too, so two scalars compare as {@code =} does whichever side the literal is on. A
   * list keeps the meaning of the side it is written on: on the left any item may match, on the right it is one value.
   */
  @Test
  void nullSafeEqualityWithTheLiteralOnTheLeft() {
    createReversedComparisonData();
    for (final String typeName : new String[] { "Plain", "Indexed" }) {
      assertThat(rows("SELECT id FROM " + typeName + " WHERE '2024-06-01 12:00:00' <=> dt", null)).isEqualTo("[3]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE :p <=> dt", Map.of("p", "2024-06-01 12:00:00"))).isEqualTo("[3]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE true <=> i", null)).isEqualTo(
          rows("SELECT id FROM " + typeName + " WHERE i <=> true", null));
      assertThat(rows("SELECT id FROM " + typeName + " WHERE '10' <=> i", null)).isEqualTo("[4]");
      assertThat(rows("SELECT id FROM " + typeName + " WHERE null <=> i", null)).isEqualTo("[6]");
    }

    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Tagged");
      database.newDocument("Tagged").set("id", 1).set("tags", List.of("a", "b")).save();
      database.newDocument("Tagged").set("id", 2).set("tags", List.of("c")).save();
      database.newDocument("Tagged").set("id", 3).set("tags", List.of("a")).save();
    });
    // "=" and "<>" read a list alike on either side, so the mirror leaves them answering what the property-first form answers
    for (final String operator : new String[] { "=", "<>" }) {
      assertThat(rows("SELECT id FROM Tagged WHERE 'a' " + operator + " tags", null)).as("'a' %s tags", operator)
          .isEqualTo(rows("SELECT id FROM Tagged WHERE tags " + operator + " 'a'", null));
      assertThat(rows("SELECT id FROM Tagged WHERE ['a'] " + operator + " tags", null)).as("['a'] %s tags", operator)
          .isEqualTo(rows("SELECT id FROM Tagged WHERE tags " + operator + " ['a']", null));
    }
    // the list on the left: any of its items
    assertThat(rows("SELECT id FROM Tagged WHERE tags <=> 'a'", null)).isEqualTo("[1, 3]");
    // the list on the right is one value, which the string is not
    assertThat(rows("SELECT id FROM Tagged WHERE 'a' <=> tags", null)).isEqualTo("[]");
  }

  /** The ids the query answers, sorted, or the class of the exception it raised. */
  private String rows(final String sql, final Map<String, Object> params) {
    final TreeSet<Integer> ids = new TreeSet<>();
    try (final ResultSet result = params == null ? database.query("sql", sql) : database.query("sql", sql, params)) {
      while (result.hasNext())
        ids.add(result.next().<Integer>getProperty("id"));
    } catch (final RuntimeException e) {
      return "error " + e.getClass().getSimpleName();
    }
    return ids.toString();
  }

  /*
   * A comparison of a DATETIME or a DATE with a string literal, or with a string bound to a parameter, converts the string to the
   * class of the compared value once per execution, not once per record (issue #12713).
   * <p>
   * The operators were handed the raw string on every row and converted it with {@code Type.convertOrNull}, so
   * {@code DateUtils.parseDateTime} ran once per record: a scan of 500,000 records spent 70% of its time parsing the one literal.
   * These tests pin the answer of every shape that converts the string, which the change must leave as it was: each operator,
   * {@code BETWEEN} and {@code IN}, a literal and a parameter, a DATE against a datetime string (issue #10206), a string that is no
   * date (#5900), an operand met with a different class on every row, and a parallel scan, whose workers evaluate one condition
   * concurrently. The last tests count the conversions one execution makes, through the memo it converts with.
   */
  private static final String LITERAL = "2024-06-01 00:00:00";

  private static final int    ROWS    = 1_000;

  private void createConversionData() {
    database.command("sql", "CREATE DOCUMENT TYPE E");
    database.command("sql", "CREATE PROPERTY E.id INTEGER");
    database.command("sql", "CREATE PROPERTY E.ts DATETIME");
    database.command("sql", "CREATE PROPERTY E.d DATE");
    // v is not declared: its class changes from one row to the next, so a conversion remembered for one class must not answer
    // the next row
    database.transaction(() -> {
      row(1, LocalDateTime.of(2024, 5, 31, 23, 59, 59), LocalDate.of(2024, 5, 31), LocalDateTime.of(2024, 6, 2, 0, 0));
      row(2, LocalDateTime.of(2024, 6, 1, 0, 0), LocalDate.of(2024, 6, 1), LocalDate.of(2024, 6, 2));
      row(3, LocalDateTime.of(2024, 6, 1, 12, 0), LocalDate.of(2024, 6, 1), LocalDateTime.of(2024, 5, 1, 0, 0));
      row(4, LocalDateTime.of(2024, 6, 2, 0, 0), LocalDate.of(2024, 6, 2), LocalDate.of(2024, 5, 1));
      row(5, LocalDateTime.of(2024, 7, 1, 0, 0), LocalDate.of(2024, 7, 1), "2024-07-01");
      row(6, null, null, 5L);
      row(7, LocalDateTime.of(2024, 7, 15, 8, 30), LocalDate.of(2024, 7, 15), LocalDate.of(2024, 6, 1));
    });
  }

  private void row(final int id, final LocalDateTime ts, final LocalDate d, final Object v) {
    database.newDocument("E").set("id", id, "ts", ts, "d", d, "v", v).save();
  }

  // Regression: #12713
  @Test
  void everyOperatorAgainstAStringLiteral() {
    createConversionData();
    assertThat(ids("SELECT id FROM E WHERE ts > '" + LITERAL + "'")).containsExactly(3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts >= '" + LITERAL + "'")).containsExactly(2, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts < '" + LITERAL + "'")).containsExactly(1);
    assertThat(ids("SELECT id FROM E WHERE ts <= '" + LITERAL + "'")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM E WHERE ts = '" + LITERAL + "'")).containsExactly(2);
    assertThat(ids("SELECT id FROM E WHERE ts <> '" + LITERAL + "'")).containsExactly(1, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts != '" + LITERAL + "'")).containsExactly(1, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts <=> '" + LITERAL + "'")).containsExactly(2);
    assertThat(ids("SELECT id FROM E WHERE NOT (ts > '" + LITERAL + "')")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM E WHERE ts > '2024-06-01T00:00:00'")).containsExactly(3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts BETWEEN '" + LITERAL + "' AND '2024-07-01 00:00:00'")).containsExactly(2, 3, 4, 5);
    assertThat(ids("SELECT id FROM E WHERE ts IN ['" + LITERAL + "', '2024-06-02 00:00:00']")).containsExactly(2, 4);
    assertThat(ids("SELECT id FROM E WHERE ts NOT IN ['" + LITERAL + "', '2024-06-02 00:00:00']")).containsExactly(1, 3, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts IN '" + LITERAL + "'")).containsExactly(2);
  }

  // Regression: #12713
  @Test
  void everyOperatorAgainstAStringParameter() {
    createConversionData();
    assertThat(ids("SELECT id FROM E WHERE ts > ?", LITERAL)).containsExactly(3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts >= ?", LITERAL)).containsExactly(2, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts < ?", LITERAL)).containsExactly(1);
    assertThat(ids("SELECT id FROM E WHERE ts <= ?", LITERAL)).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM E WHERE ts = ?", LITERAL)).containsExactly(2);
    assertThat(ids("SELECT id FROM E WHERE ts <> ?", LITERAL)).containsExactly(1, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts BETWEEN ? AND ?", LITERAL, "2024-07-01 00:00:00")).containsExactly(2, 3, 4, 5);
    assertThat(ids("SELECT id FROM E WHERE ts IN ?", List.of(LITERAL, "2024-06-02 00:00:00"))).containsExactly(2, 4);
    assertThat(ids("SELECT id FROM E WHERE ts NOT IN ?", List.of(LITERAL, "2024-06-02 00:00:00"))).containsExactly(1, 3, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts IN ?", (Object) new String[] { LITERAL, "2024-06-02 00:00:00" })).containsExactly(2, 4);

    try (final ResultSet rs = database.query("sql", "SELECT id FROM E WHERE ts > :d AND ts < :e",
        Map.of("d", LITERAL, "e", "2024-07-01 00:00:00"))) {
      assertThat(sorted(rs)).containsExactly(3, 4);
    }
  }

  // Regression: #12713
  /** A DATE against a string that carries a time of day reads the day the string names (issue #10206). */
  @Test
  void aDateAgainstADatetimeString() {
    createConversionData();
    assertThat(ids("SELECT id FROM E WHERE d = '2024-06-01 12:00:00'")).containsExactly(2, 3);
    assertThat(ids("SELECT id FROM E WHERE d > '2024-06-01 12:00:00'")).containsExactly(4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE d >= '2024-06-01 12:00:00'")).containsExactly(2, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE d < '2024-06-01 12:00:00'")).containsExactly(1);
    assertThat(ids("SELECT id FROM E WHERE d <= ?", "2024-06-01 12:00:00")).containsExactly(1, 2, 3);
    assertThat(ids("SELECT id FROM E WHERE d <> '2024-06-01'")).containsExactly(1, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE d BETWEEN '2024-06-01' AND '2024-07-01 23:00:00'")).containsExactly(2, 3, 4, 5);
    assertThat(ids("SELECT id FROM E WHERE d IN ['2024-06-01', '2024-07-15 10:00:00']")).containsExactly(2, 3, 7);
  }

  // Regression: #12713
  /** A string that is no date has no defined order against a datetime and is equal to none (#5900). */
  @Test
  void aStringThatIsNoDate() {
    createConversionData();
    assertThat(ids("SELECT id FROM E WHERE ts > 'not a date'")).isEmpty();
    assertThat(ids("SELECT id FROM E WHERE ts <= 'not a date'")).isEmpty();
    assertThat(ids("SELECT id FROM E WHERE ts = 'not a date'")).isEmpty();
    assertThat(ids("SELECT id FROM E WHERE ts <> 'not a date'")).containsExactly(1, 2, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts BETWEEN 'not a date' AND '2025-01-01 00:00:00'")).isEmpty();
    assertThat(ids("SELECT id FROM E WHERE ts BETWEEN '2020-01-01 00:00:00' AND 'not a date'")).isEmpty();
    assertThat(ids("SELECT id FROM E WHERE ts IN ['not a date']")).isEmpty();
    assertThat(ids("SELECT id FROM E WHERE ts NOT IN ['not a date']")).containsExactly(1, 2, 3, 4, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE ts > ?", "")).isEmpty();
  }

  // Regression: #12713
  /**
   * One string compared with a value whose class changes from row to row is converted to each class it meets: a LocalDateTime, a
   * LocalDate (the day the string names), a string (compared as a string), a number (no order).
   */
  @Test
  void anOperandMetWithADifferentClassOnEveryRow() {
    createConversionData();
    assertThat(ids("SELECT id FROM E WHERE v > '" + LITERAL + "'")).containsExactly(1, 2, 5);
    assertThat(ids("SELECT id FROM E WHERE v >= ?", LITERAL)).containsExactly(1, 2, 5, 7);
    assertThat(ids("SELECT id FROM E WHERE v < '" + LITERAL + "'")).containsExactly(3, 4);
    assertThat(ids("SELECT id FROM E WHERE v = '" + LITERAL + "'")).containsExactly(7);
    assertThat(ids("SELECT id FROM E WHERE v <> '" + LITERAL + "'")).containsExactly(1, 2, 3, 4, 5, 6);
    assertThat(ids("SELECT id FROM E WHERE v BETWEEN '" + LITERAL + "' AND '2024-06-30 00:00:00'")).containsExactly(1, 2, 7);
    assertThat(ids("SELECT id FROM E WHERE v IN ['2024-06-02 00:00:00', '2024-06-01']")).containsExactly(1, 2, 7);
    assertThat(ids("SELECT id FROM E WHERE v > '4'")).containsExactly(1, 2, 3, 4, 6, 7);
  }

  // Regression: #12713
  /**
   * A string read under the database's datetime format is read under the format of the execution that compares it: a format set
   * between two executions of one cached statement reaches the second.
   */
  @Test
  void aDatetimeFormatSetBetweenTwoExecutionsReachesTheSecond() {
    createConversionData();
    // the literal stays in the cached statement, the same string object for both executions
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, false);
    final String query = "SELECT id FROM E WHERE ts > '01/06/2024 00:00:00'";
    assertThat(ids(query)).isEmpty();

    database.getSchema().setDateTimeFormat("dd/MM/yyyy HH:mm:ss");
    assertThat(ids(query)).containsExactly(3, 4, 5, 7);
  }

  // Regression: #12713
  /** The workers of a parallel scan evaluate one condition concurrently, and answer what the sequential scan answers. */
  @Test
  void aParallelScanAnswersWhatTheSequentialScanAnswers() {
    createConversionData();
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    database.getSchema().createDocumentType("P", 4);
    database.command("sql", "CREATE PROPERTY P.ts DATETIME");
    final LocalDateTime start = LocalDateTime.of(2024, 1, 1, 0, 0);
    final int rows = 20_000;
    database.transaction(() -> {
      for (int i = 0; i < rows; i++)
        database.newDocument("P").set("id", i, "ts", start.plusMinutes(37L * i)).save();
    });
    final LocalDateTime from = LocalDateTime.of(2024, 3, 1, 0, 0);
    final LocalDateTime to = LocalDateTime.of(2024, 6, 1, 0, 0);
    int after = 0;
    int between = 0;
    for (int i = 0; i < rows; i++) {
      final LocalDateTime ts = start.plusMinutes(37L * i);
      if (ts.isAfter(to))
        ++after;
      if (!ts.isBefore(from) && !ts.isAfter(to))
        ++between;
    }

    final String query = "SELECT id FROM P WHERE ts > '" + LITERAL + "'";
    final String range = "SELECT id FROM P WHERE ts BETWEEN '2024-03-01 00:00:00' AND '" + LITERAL + "'";
    final String list = "SELECT id FROM P WHERE ts NOT IN ['" + LITERAL + "', '2024-03-01 00:00:00']";
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
      assertThat(rs.next().<String>getProperty("executionPlanAsString")).contains("(parallel)");
    }
    assertThat(ids(query)).hasSize(after);
    assertThat(ids("SELECT id FROM P WHERE ts > ?", LITERAL)).hasSize(after);
    assertThat(ids(range)).hasSize(between);
    // 2024-06-01T00:00 is no row (37 minutes do not divide the minutes from the start), 2024-03-01T00:00 is not either
    assertThat(ids(list)).hasSize(rows);

    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
    assertThat(ids(query)).hasSize(after);
    assertThat(ids(range)).hasSize(between);
  }

  // Regression: #12713
  /**
   * Each comparison operator converts the string once for an execution, however many records it compares, and a new execution
   * converts it again: its memo lives in the context of the execution, not on the node of the cached plan.
   */
  @Test
  void aComparisonConvertsItsStringOncePerExecution() {
    createConversionData();
    final LocalDateTime bound = LocalDateTime.of(2024, 6, 1, 0, 0);
    for (final String operator : new String[] { ">", ">=", "<", "<=", "=", "<>", "!=", "<=>" }) {
      final BinaryCondition condition = (BinaryCondition) condition("ts " + operator + " '" + LITERAL + "'");
      final BasicCommandContext context = context();
      for (int i = 0; i < ROWS; i++) {
        final LocalDateTime ts = bound.plusHours(i - ROWS / 2);
        assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).as("%s at %s", operator, ts)
            .isEqualTo(expected(operator, ts.compareTo(bound)));
      }
      final ConstantOperandConversion conversion = condition.rightConversion(context);
      assertThat(conversion.conversions()).as(operator).isEqualTo(1);

      final BasicCommandContext nextExecution = context();
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", bound)), nextExecution)).as(operator)
          .isEqualTo(expected(operator, 0));
      assertThat(condition.rightConversion(nextExecution)).as(operator).isNotSameAs(conversion);
      assertThat(condition.rightConversion(nextExecution).conversions()).as(operator).isEqualTo(1);
    }
  }

  // Regression: #12713
  @Test
  void aParameterIsConvertedOncePerExecution() {
    createConversionData();
    final LocalDateTime bound = LocalDateTime.of(2024, 6, 1, 0, 0);
    final BinaryCondition condition = (BinaryCondition) condition("ts > ?");
    final BasicCommandContext context = context();
    context.setInputParameters(new Object[] { LITERAL });
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = bound.plusHours(i - ROWS / 2);
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).isEqualTo(ts.isAfter(bound));
    }
    assertThat(condition.rightConversion(context).conversions()).isEqualTo(1);
  }

  // Regression: #12713
  /**
   * A DATE and a DATETIME met in turn by one operand (a schemaless property): each row answers for its own class, and the operand
   * is converted once per class, not once per row that alternates.
   */
  @Test
  void anOperandMetWithTwoClassesInTurnIsConvertedOncePerClass() {
    createConversionData();
    final BinaryCondition condition = (BinaryCondition) condition("v >= '" + LITERAL + "'");
    final BasicCommandContext context = context();
    for (int i = 0; i < ROWS; i++) {
      assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDate.of(2024, 6, 1))), context)).isTrue();
      assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDateTime.of(2024, 5, 31, 23, 0))), context)).isFalse();
      assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDate.of(2024, 5, 31))), context)).isFalse();
      assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDateTime.of(2024, 6, 1, 0, 0))), context)).isTrue();
    }
    assertThat(condition.rightConversion(context).conversions()).isEqualTo(2);

    // a third class pushes out the oldest entry and is answered for itself, and the two most recent stay remembered
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", "2024-06-01 00:00:01")), context)).isTrue();
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", 5L)), context)).isFalse();
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDateTime.of(2024, 6, 1, 0, 0))), context)).isTrue();
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDate.of(2024, 6, 1))), context)).isTrue();
    assertThat(condition.evaluate(new ResultInternal(Map.of("v", LocalDateTime.of(2024, 6, 2, 0, 0))), context)).isTrue();
  }

  // Regression: #12713
  /** An operand that is not a literal or a parameter is converted as it was, with no memo: its string may change per record. */
  @Test
  void aPropertyOperandHasNoMemo() {
    createConversionData();
    final BinaryCondition condition = (BinaryCondition) condition("ts > s");
    final BasicCommandContext context = context();
    assertThat(condition.evaluate(new ResultInternal(Map.of("ts", LocalDateTime.of(2024, 6, 2, 0, 0), "s", LITERAL)), context)).isTrue();
    assertThat(condition.evaluate(new ResultInternal(Map.of("ts", LocalDateTime.of(2024, 6, 2, 0, 0), "s", "2024-07-01 00:00:00")),
        context)).isFalse();
    assertThat(condition.rightConversion(context).conversions()).isZero();
  }

  // Regression: #12713
  @Test
  void aBetweenConvertsEachBoundOncePerExecution() {
    createConversionData();
    final LocalDateTime from = LocalDateTime.of(2024, 6, 1, 0, 0);
    final LocalDateTime to = LocalDateTime.of(2024, 6, 2, 0, 0);
    final BetweenCondition condition = (BetweenCondition) condition("ts BETWEEN '" + LITERAL + "' AND '2024-06-02 00:00:00'");
    final BasicCommandContext context = context();
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = from.plusHours(i - ROWS / 2);
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).as("%s", ts)
          .isEqualTo(!ts.isBefore(from) && !ts.isAfter(to));
    }
    assertThat(condition.boundConversion(context, true).conversions()).isEqualTo(1);
    assertThat(condition.boundConversion(context, false).conversions()).isEqualTo(1);
  }

  // Regression: #12713
  @Test
  void anInListConvertsEachItemOncePerExecution() {
    createConversionData();
    final LocalDateTime first = LocalDateTime.of(2024, 6, 1, 0, 0);
    final LocalDateTime second = LocalDateTime.of(2024, 6, 2, 0, 0);
    final InListMembership membership = InListMembership.build(List.of(LITERAL, "2024-06-02 00:00:00"), false, null);
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = first.plusHours(i - ROWS / 2);
      assertThat(membership.evaluate(ts)).as("%s", ts).isEqualTo(ts.equals(first) || ts.equals(second));
    }
    assertThat(membership.conversions()).isEqualTo(2);
  }

  private static boolean expected(final String operator, final int order) {
    return switch (operator) {
      case ">" -> order > 0;
      case ">=" -> order >= 0;
      case "<" -> order < 0;
      case "<=" -> order <= 0;
      case "=", "<=>" -> order == 0;
      default -> order != 0;
    };
  }

  private static BooleanExpression condition(final String condition) {
    final SelectStatement statement = (SelectStatement) new SQLAntlrParser(null).parse("SELECT FROM E WHERE " + condition);
    return statement.getWhereClause().flatten().getFirst().getSubBlocks().getFirst();
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private List<Integer> ids(final String query, final Object... args) {
    try (final ResultSet rs = database.query("sql", query, args)) {
      return sorted(rs);
    }
  }

  private static List<Integer> sorted(final ResultSet rs) {
    final List<Integer> ids = new ArrayList<>();
    while (rs.hasNext())
      ids.add(rs.next().<Integer>getProperty("id"));
    Collections.sort(ids);
    return ids;
  }

  /*
   * A call over literals or parameters that answers one value for an execution, such as
   * {@code date('2024-06-01 00:00:00', 'yyyy-MM-dd HH:mm:ss')}, is evaluated once per execution by a comparison or a {@code BETWEEN},
   * not once per record (issue #13523). A call whose answer may change from one record to the next ({@code date()} and
   * {@code sysdate()} read the clock) is still evaluated on every record, and a new execution evaluates the call again.
   */
  private static final String FORMAT  = "yyyy-MM-dd HH:mm:ss";

  private static final String DATE    = "date('" + LITERAL + "', '" + FORMAT + "')";

  private void createCallData() {
    database.command("sql", "CREATE DOCUMENT TYPE E");
    database.command("sql", "CREATE PROPERTY E.id INTEGER");
    database.command("sql", "CREATE PROPERTY E.ts DATETIME");
    database.transaction(() -> {
      rowCall(1, LocalDateTime.of(2024, 5, 31, 23, 59, 59));
      rowCall(2, LocalDateTime.of(2024, 6, 1, 0, 0));
      rowCall(3, LocalDateTime.of(2024, 6, 1, 12, 0));
      rowCall(4, LocalDateTime.of(2024, 6, 2, 0, 0));
      rowCall(5, LocalDateTime.of(2024, 7, 1, 0, 0));
      rowCall(6, null);
    });
  }

  private void rowCall(final int id, final LocalDateTime ts) {
    database.newDocument("E").set("id", id, "ts", ts).save();
  }

  // Regression: #13523
  /** The call answers what the literal and the parameter answer, on either side of the comparison and as a bound. */
  @Test
  void aCallAnswersWhatTheLiteralAndTheParameterAnswer() {
    createCallData();
    final LocalDateTime bound = LocalDateTime.of(2024, 6, 1, 0, 0);
    for (final boolean parameterized : new boolean[] { true, false }) {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_LITERAL_PARAMETERIZATION, parameterized);
      assertThat(idsCall("SELECT id FROM E WHERE ts > " + DATE)).containsExactly(3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts > '" + LITERAL + "'")).containsExactly(3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts > ?", bound)).containsExactly(3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts >= " + DATE)).containsExactly(2, 3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts < " + DATE)).containsExactly(1);
      assertThat(idsCall("SELECT id FROM E WHERE ts = " + DATE)).containsExactly(2);
      assertThat(idsCall("SELECT id FROM E WHERE ts <> " + DATE)).containsExactly(1, 3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE " + DATE + " < ts")).containsExactly(3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts BETWEEN " + DATE + " AND date('2024-07-01 00:00:00', '" + FORMAT + "')"))
          .containsExactly(2, 3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts BETWEEN '" + LITERAL + "' AND '2024-07-01 00:00:00'")).containsExactly(2, 3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts > date(?, ?)", LITERAL, FORMAT)).containsExactly(3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts > date(?, ?)", "2024-06-02 00:00:00", FORMAT)).containsExactly(5);
      // with no argument the call is the clock, later than every rowCall
      assertThat(idsCall("SELECT id FROM E WHERE ts < date()")).containsExactly(1, 2, 3, 4, 5);
      assertThat(idsCall("SELECT id FROM E WHERE ts < sysdate()")).containsExactly(1, 2, 3, 4, 5);
    }
  }

  // Regression: #13523
  /** The call is evaluated once for an execution, however many records it compares, and a new execution evaluates it again. */
  @Test
  void aComparisonEvaluatesTheCallOncePerExecution() {
    createCallData();
    final LocalDateTime bound = LocalDateTime.of(2024, 6, 1, 0, 0);
    final BinaryCondition condition = (BinaryCondition) condition("ts > " + DATE);
    assertThat(condition.rightOperand().isCallOverConstants()).isTrue();
    assertThat(condition.leftOperand().isCallOverConstants()).isFalse();

    final BasicCommandContext context = context();
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = bound.plusHours(i - ROWS / 2);
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).as("%s", ts).isEqualTo(ts.isAfter(bound));
    }
    final ConstantCallOperand.Memo memo = condition.rightOperand().memo(context);
    assertThat(memo.computations()).isEqualTo(1);
    assertThat(memo.holdsTheValue()).isTrue();

    final BasicCommandContext nextExecution = context();
    assertThat(condition.evaluate(new ResultInternal(Map.of("ts", bound.plusHours(1))), nextExecution)).isTrue();
    assertThat(condition.rightOperand().memo(nextExecution)).isNotSameAs(memo);
    assertThat(condition.rightOperand().memo(nextExecution).computations()).isEqualTo(1);
  }

  // Regression: #13523
  @Test
  void aCallOnTheLeftIsEvaluatedOncePerExecution() {
    createCallData();
    final LocalDateTime bound = LocalDateTime.of(2024, 6, 1, 0, 0);
    final BinaryCondition condition = (BinaryCondition) condition(DATE + " < ts");
    final BasicCommandContext context = context();
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = bound.plusHours(i - ROWS / 2);
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).as("%s", ts).isEqualTo(ts.isAfter(bound));
    }
    assertThat(condition.leftOperand().memo(context).computations()).isEqualTo(1);
  }

  // Regression: #13523
  @Test
  void aBetweenEvaluatesEachBoundOncePerExecution() {
    createCallData();
    final LocalDateTime from = LocalDateTime.of(2024, 6, 1, 0, 0);
    final LocalDateTime to = LocalDateTime.of(2024, 6, 2, 0, 0);
    final BetweenCondition condition = (BetweenCondition) condition(
        "ts BETWEEN " + DATE + " AND date('2024-06-02 00:00:00', '" + FORMAT + "')");
    final BasicCommandContext context = context();
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = from.plusHours(i - ROWS / 2);
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).as("%s", ts)
          .isEqualTo(!ts.isBefore(from) && !ts.isAfter(to));
    }
    assertThat(condition.boundOperand(true).memo(context).computations()).isEqualTo(1);
    assertThat(condition.boundOperand(true).memo(context).holdsTheValue()).isTrue();
    assertThat(condition.boundOperand(false).memo(context).computations()).isEqualTo(1);
    assertThat(condition.boundOperand(false).memo(context).holdsTheValue()).isTrue();
  }

  // Regression: #13523
  @Test
  void aCallOverParametersIsEvaluatedOncePerExecution() {
    createCallData();
    final LocalDateTime bound = LocalDateTime.of(2024, 6, 1, 0, 0);
    final BinaryCondition condition = (BinaryCondition) condition("ts > date(?, ?)");
    final BasicCommandContext context = context();
    context.setInputParameters(new Object[] { LITERAL, FORMAT });
    for (int i = 0; i < ROWS; i++) {
      final LocalDateTime ts = bound.plusHours(i - ROWS / 2);
      assertThat(condition.evaluate(new ResultInternal(Map.of("ts", ts)), context)).isEqualTo(ts.isAfter(bound));
    }
    assertThat(condition.rightOperand().memo(context).computations()).isEqualTo(1);
    assertThat(condition.rightOperand().memo(context).holdsTheValue()).isTrue();
  }

  // Regression: #13523
  /**
   * A context that reaches the memo of its parent, with parameters of its own, answers for its own parameters: the value is kept
   * with the parameters it was computed with.
   */
  @Test
  void aNestedContextWithOtherParametersComputesItsOwnValue() {
    createCallData();
    final BinaryCondition condition = (BinaryCondition) condition("ts > date(?, ?)");
    final BasicCommandContext parent = context();
    parent.setInputParameters(new Object[] { LITERAL, FORMAT });
    final ResultInternal rowCall = new ResultInternal(Map.of("ts", LocalDateTime.of(2024, 6, 1, 12, 0)));
    assertThat(condition.evaluate(rowCall, parent)).isTrue();

    final BasicCommandContext child = context();
    child.setParent(parent);
    child.setInputParameters(new Object[] { "2024-06-02 00:00:00", FORMAT });
    assertThat(condition.evaluate(rowCall, child)).isFalse();
    assertThat(condition.evaluate(rowCall, child)).isFalse();
    assertThat(condition.evaluate(rowCall, parent)).isTrue();
  }

  // Regression: #13523
  /** A cached statement run with other parameters answers for them. */
  @Test
  void aCachedStatementRunWithOtherParametersAnswersForThem() {
    createCallData();
    final String query = "SELECT id FROM E WHERE ts > date(?, '" + FORMAT + "')";
    assertThat(idsCall(query, LITERAL)).containsExactly(3, 4, 5);
    assertThat(idsCall(query, "2024-06-02 00:00:00")).containsExactly(5);
    assertThat(idsCall(query, "2024-05-01 00:00:00")).containsExactly(1, 2, 3, 4, 5);
  }

  // Regression: #13523
  /** The clock is read on every record: {@code date()} with no argument or a null one, and {@code sysdate()}. */
  @Test
  void theClockIsReadOnEveryRecord() {
    createCallData();
    for (final String call : new String[] { "date()", "sysdate()", "date(?)", "date(null)" }) {
      final BinaryCondition condition = (BinaryCondition) condition("ts < " + call);
      final BasicCommandContext context = context();
      context.setInputParameters(new Object[] { null });
      for (int i = 0; i < 10; i++)
        assertThat(condition.evaluate(new ResultInternal(Map.of("ts", LocalDateTime.of(2024, 6, 1, 0, 0))), context)).as(call).isTrue();
      assertThat(condition.rightOperand().memo(context).holdsTheValue()).as(call).isFalse();
    }
  }

  // Regression: #13523
  /** A call over a property, or with a modifier, is no call over constants: it is evaluated on every record as before. */
  @Test
  void aCallOverAPropertyIsEvaluatedOnEveryRecord() {
    createCallData();
    assertThat(((BinaryCondition) condition("ts > date(s, '" + FORMAT + "')")).rightOperand().isCallOverConstants()).isFalse();
    assertThat(((BinaryCondition) condition("ts > " + DATE + ".format('yyyy')")).rightOperand().isCallOverConstants()).isFalse();
    assertThat(((BinaryCondition) condition("ts > max(1)")).rightOperand().isCallOverConstants()).isFalse();
    assertThat(((BinaryCondition) condition("ts > out('X')")).rightOperand().isCallOverConstants()).isFalse();

    final BinaryCondition condition = (BinaryCondition) condition("ts > date(s, '" + FORMAT + "')");
    final BasicCommandContext context = context();
    assertThat(condition.evaluate(new ResultInternal(Map.of("ts", LocalDateTime.of(2024, 6, 2, 0, 0), "s", LITERAL)), context)).isTrue();
    assertThat(condition.evaluate(new ResultInternal(Map.of("ts", LocalDateTime.of(2024, 6, 2, 0, 0), "s", "2024-07-01 00:00:00")),
        context)).isFalse();
  }

  // Regression: #13523
  /** A deterministic built-in over a parameter answers one value for an execution as well. */
  @Test
  void aDeterministicCallOverAParameterIsEvaluatedOncePerExecution() {
    createCallData();
    final BinaryCondition condition = (BinaryCondition) condition("v > abs(?)");
    final BasicCommandContext context = context();
    context.setInputParameters(new Object[] { -5 });
    for (int i = 0; i < ROWS; i++)
      assertThat(condition.evaluate(new ResultInternal(Map.of("v", i)), context)).isEqualTo(i > 5);
    assertThat(condition.rightOperand().memo(context).computations()).isEqualTo(1);
    assertThat(condition.rightOperand().memo(context).holdsTheValue()).isTrue();
  }

  private List<Integer> idsCall(final String query, final Object... args) {
    try (final ResultSet rs = database.query("sql", query, args)) {
      final List<Integer> idsCall = new ArrayList<>();
      while (rs.hasNext())
        idsCall.add(rs.next().<Integer>getProperty("id"));
      Collections.sort(idsCall);
      return idsCall;
    }
  }

  // Regression: #16135
  /**
   * Two values of one class are compared as they are: nothing is converted, so which operand is the constant is not asked. Asking it is
   * a lookup through the whole hierarchy of contexts, which a SQL MATCH paid on every vertex it reached.
   */
  @Test
  void twoValuesOfOneClassAskNothingOfTheContext() {
    for (final String comparison : new String[] { "a = b", "a <> b", "a < b", "a >= b", "a = $x", "$x = a", "a <=> b",
        "@rid = $matched.u.@rid" }) {
      final BinaryCondition condition = (BinaryCondition) condition(comparison);
      final LookupCountingContext context = new LookupCountingContext();
      context.setDatabase(database);
      context.setVariable("x", 7);
      final ResultInternal matched = new ResultInternal(Map.of("@rid", new RID(1, 7)));
      context.setVariable("matched", new ResultInternal(Map.of("u", matched)));
      for (int i = 0; i < ROWS; i++)
        condition.evaluate(new ResultInternal(Map.of("a", i, "b", 7, "@rid", new RID(1, i))), context);
      assertThat(context.lookups).as(comparison).isZero();
    }
  }

  // Regression: #16135
  /** Two values of one class answer alike whether an operand is a property or a literal, on whichever side the literal stands. */
  @Test
  void twoValuesOfOneClassAnswerAlikeWhicheverOperandIsTheConstant() {
    final Object[][] values = { { "5", 5, 3, 9 }, { "'10'", "10", "1", "9" }, { "1.5", 1.5F, 0.5F, 2F }, { "[1,2]",
        new ArrayList<>(List.of(1, 2)), new ArrayList<>(List.of(1)), new ArrayList<>(List.of(3)) } };
    for (final Object[] value : values) {
      final String literal = (String) value[0];
      for (final String[] operator : OPERATORS)
        for (int v = 1; v < value.length; v++) {
          final ResultInternal row = new ResultInternal(Map.of("a", value[v], "b", value[1]));
          final Boolean byValue = condition("a " + operator[0] + " b").evaluate(row, context());
          assertThat(byValue).as("%s %s %s", value[v], operator[0], literal).isEqualTo(expected(operator[0], v == 1 ? 0 : v == 2 ? -1 : 1));
          assertThat(condition("a " + operator[0] + " " + literal).evaluate(row, context())).as("%s %s %s", value[v], operator[0], literal)
              .isEqualTo(byValue);
          assertThat(condition(literal + " " + operator[1] + " a").evaluate(row, context())).as("%s %s %s", literal, operator[1], value[v])
              .isEqualTo(byValue);
        }
    }
  }

  // Regression: #16135
  /**
   * A constant of the class of a declared property, met from a stored record: a list whose elements are of another class is still
   * compared element by element, and a DATE and a DATETIME by their value.
   */
  @Test
  void aStoredPropertyAgainstAConstantOfItsClass() {
    database.command("sql", "CREATE DOCUMENT TYPE E");
    database.command("sql", "CREATE PROPERTY E.l LIST OF INTEGER");
    database.command("sql", "CREATE PROPERTY E.d DATE");
    database.command("sql", "CREATE PROPERTY E.ts DATETIME");
    database.transaction(() -> {
      for (int i = 1; i <= 3; i++)
        database.newDocument("E").set("id", i, "l", new ArrayList<>(List.of(i, 2)), "d", LocalDate.of(2024, 6, i), "ts",
            LocalDateTime.of(2024, 6, i, 10, 0)).save();
    });

    final Object[][] constants = { { "l", new ArrayList<>(List.of(2L, 2L)) }, { "d", LocalDate.of(2024, 6, 2) },
        { "ts", LocalDateTime.of(2024, 6, 2, 10, 0) } };
    for (final Object[] constant : constants)
      for (final String[] operator : OPERATORS) {
        final List<Integer> expected = new ArrayList<>();
        for (int i = 1; i <= 3; i++)
          if (expected(operator[0], Integer.compare(i, 2)))
            expected.add(i);
        final String right = constant[0] + " " + operator[0] + " ?";
        final String left = "? " + operator[1] + " " + constant[0];
        assertThat(ids("SELECT FROM E WHERE " + right, constant[1])).as("%s, %s", right, constant[1]).isEqualTo(expected);
        assertThat(ids("SELECT FROM E WHERE " + left, constant[1])).as("%s, %s", left, constant[1]).isEqualTo(expected);
      }
    assertThat(ids("SELECT FROM E WHERE l = ['2', '2']")).containsExactly(2);
    assertThat(ids("SELECT FROM E WHERE ['2', '2'] = l")).containsExactly(2);
  }

  private static final class LookupCountingContext extends BasicCommandContext {
    private int lookups;

    @Override
    public Object getCachedValue(final String key) {
      ++lookups;
      return super.getCachedValue(key);
    }
  }
}
