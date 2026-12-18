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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.function.sql.math.SQLFunctionAverage;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Arithmetic and aggregates in SQL over every numeric width: bound parameters of unusual numeric classes, sums that overflow a
 * LONG, BYTE operands, and the hardwired aggregate shortcuts that must keep the expression around the aggregate.
 */
class SqlAggregateArithmeticTest extends TestHelper {

  // ---- #7917: arithmetic on a bound BigInteger or Byte parameter ----
  /*
   * The SQL surface of issue #7917: a BigInteger or Byte bound as a query parameter reaches MathExpression.Operator.apply
   * unconverted, so SELECT abs(:big) + 1 answered HTTP 500 with an IllegalArgumentException from the expression evaluator while
   * the comparison of the identical pair, which #7669 fixed, answered correctly.
   */

  /** Regression test for issue #7917. */
  @Test
  void arithmeticOnABoundBigIntegerParameterWorks() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.begin();
    try {
      database.command("sql", "INSERT INTO T SET n = 1");
    } finally {
      database.commit();
    }

    final BigInteger big = BigInteger.valueOf(2).pow(70);

    try (final ResultSet rs = database.query("sql", "SELECT abs(:big) + 1 AS r FROM T", Map.of("big", big))) {
      final Number r = rs.next().getProperty("r");
      assertThat(new BigDecimal(r.toString())).isEqualByComparingTo(new BigDecimal(big.add(BigInteger.ONE)));
    }

    try (final ResultSet rs = database.query("sql", "SELECT 1 + :big AS r FROM T", Map.of("big", big))) {
      final Number r = rs.next().getProperty("r");
      assertThat(new BigDecimal(r.toString())).isEqualByComparingTo(new BigDecimal(big.add(BigInteger.ONE)));
    }

    // the comparison path, which has worked since #7669 - here so the two stay pinned together
    try (final ResultSet rs = database.query("sql", "SELECT FROM T WHERE n < :big", Map.of("big", big))) {
      assertThat(rs.hasNext()).isTrue();
    }
  }

  /** Regression test for issue #7917. */
  @Test
  void arithmeticOnABoundByteParameterWorks() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.begin();
    try {
      database.command("sql", "INSERT INTO T SET n = 1");
    } finally {
      database.commit();
    }

    try (final ResultSet rs = database.query("sql", "SELECT :b + 1 AS r FROM T", Map.of("b", (byte) 2))) {
      assertThat(((Number) rs.next().getProperty("r")).longValue()).isEqualTo(3L);
    }
  }

  // ---- #8974: sum() over LONG values widens instead of wrapping ----
  /*
   * sum() over LONG values wrapped silently past Long.MAX_VALUE and SQL avg() was computed from the wrapped sum.
   */

  private void longSumSetup() {
    database.command("sql", "CREATE VERTEX TYPE L");
    database.command("sql", "CREATE PROPERTY L.n LONG");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.newVertex("L").set("n", 4_000_000_000_000_000_000L).save();
    });
  }

  /** Regression test for issue #8974. */
  @Test
  void sqlSumWidens() {
    longSumSetup();
    try (final ResultSet rs = database.query("sql", "SELECT sum(n) AS s, avg(n) AS a FROM L")) {
      final Result row = rs.next();
      assertThat(new BigDecimal(row.<Number>getProperty("s").toString())).isEqualByComparingTo("12000000000000000000");
      assertThat(row.<Number>getProperty("a").doubleValue()).isEqualTo(4.0E18);
    }
  }

  /**
   * Regression test for issue #8974: the Cypher sum() past the long range must not wrap. Cypher has no DECIMAL, so since #12993
   * it raises the 'long overflow' ArithmeticError that + and reduce() raise instead of widening, while avg() is still exact.
   */
  @Test
  void cypherSumDoesNotWrap() {
    longSumSetup();
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:L) RETURN sum(x.n) AS s")) {
        rs.next().getProperty("s");
      }
    }).isInstanceOf(ArithmeticErrorException.class).hasMessageContaining("long overflow");

    try (final ResultSet rs = database.query("opencypher", "MATCH (x:L) RETURN avg(x.n) AS a")) {
      assertThat(rs.next().<Number>getProperty("a").doubleValue()).isEqualTo(4.0E18);
    }
  }

  /** Regression test for issue #8974. */
  @Test
  void negativeOverflowAndMixedWidths() {
    longSumSetup();
    assertThat(Type.increment(Long.MIN_VALUE, -1L)).isEqualTo(new BigDecimal("-9223372036854775809"));
    assertThat(Type.increment(Long.MAX_VALUE, 1)).isEqualTo(new BigDecimal("9223372036854775808"));
    assertThat(Type.increment(1, Long.MAX_VALUE)).isEqualTo(new BigDecimal("9223372036854775808"));
    assertThat(Type.increment((short) 1, Long.MAX_VALUE)).isEqualTo(new BigDecimal("9223372036854775808"));
    assertThat(Type.increment(Long.MAX_VALUE - 1, 1L)).isEqualTo(Long.MAX_VALUE);
  }

  /** Regression test for issue #8974. */
  @Test
  void decimalAvgKeepsDecimalResult() {
    longSumSetup();
    database.command("sql", "CREATE DOCUMENT TYPE D");
    database.command("sql", "CREATE PROPERTY D.x DECIMAL");
    database.transaction(() -> {
      database.newDocument("D").set("x", new BigDecimal("10")).save();
      database.newDocument("D").set("x", new BigDecimal("3")).save();
    });
    try (final ResultSet rs = database.query("sql", "SELECT avg(x) AS a FROM D")) {
      assertThat(rs.next().<Object>getProperty("a")).isInstanceOf(BigDecimal.class);
    }
  }

  /** Regression test for issue #8974. */
  @Test
  void negativeOverflowAndGroupedAvgAtSqlLevel() {
    longSumSetup();
    database.command("sql", "CREATE VERTEX TYPE M");
    database.command("sql", "CREATE PROPERTY M.g INTEGER");
    database.command("sql", "CREATE PROPERTY M.n LONG");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.newVertex("M").set("g", 1, "n", -4_000_000_000_000_000_000L).save();
      database.newVertex("M").set("g", 2, "n", 7L).save();
    });
    try (final ResultSet rs = database.query("sql", "SELECT g, sum(n) AS s, avg(n) AS a FROM M GROUP BY g ORDER BY g")) {
      final Result g1 = rs.next();
      assertThat(new BigDecimal(g1.<Number>getProperty("s").toString())).isEqualByComparingTo("-12000000000000000000");
      assertThat(g1.<Number>getProperty("a").doubleValue()).isEqualTo(-4.0E18);
      final Result g2 = rs.next();
      assertThat(g2.<Number>getProperty("s").longValue()).isEqualTo(7L);
      assertThat(g2.<Number>getProperty("a").doubleValue()).isEqualTo(7.0);
    }
  }

  /** Regression test for issue #8974. */
  @Test
  void widenedSumSurvivesNonFiniteOperand() {
    longSumSetup();
    final Number widened = Type.increment(Long.MAX_VALUE, 1L);
    assertThat(Type.increment(widened, Double.NaN).doubleValue()).isNaN();
    assertThat(Type.increment(widened, Double.POSITIVE_INFINITY).doubleValue()).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(Type.increment(widened, Float.NaN).floatValue()).isNaN();
  }

  /** Regression test for issue #8974. */
  @Test
  void widenedSumPlusDecimalStaysDecimal() {
    longSumSetup();
    assertThat(Type.increment(Type.increment(Long.MAX_VALUE, 1L), new BigDecimal("1.5"))).isEqualTo(new BigDecimal("9223372036854775809.5"));
  }

  /** Regression test for issue #8974. */
  @Test
  void largeSumOverManyRowsWidens() {
    longSumSetup();
    database.transaction(() -> {
      for (int i = 0; i < 3000; i++)
        database.newVertex("L").set("n", 4_000_000_000_000_000L).save();
    });
    try (final ResultSet rs = database.query("sql", "SELECT sum(n) AS s FROM L")) {
      assertThat(new BigDecimal(rs.next().<Number>getProperty("s").toString())).isEqualByComparingTo("24000000000000000000");
    }
  }

  /** Regression test for issue #8974. */
  @Test
  void averageMergesAnOverflowedPartialWithANormalOne() {
    longSumSetup();
    final SQLFunctionAverage overflowed = new SQLFunctionAverage();
    overflowed.config(new Object[] { "n" });
    for (int i = 0; i < 3; i++)
      overflowed.execute(null, null, null, new Object[] { 4_000_000_000_000_000_000L }, null);

    final SQLFunctionAverage normal = new SQLFunctionAverage();
    normal.config(new Object[] { "n" });
    normal.execute(null, null, null, new Object[] { 4_000_000_000_000_000_000L }, null);

    overflowed.mergePartial(normal);
    assertThat(((Number) overflowed.getResult()).doubleValue()).isEqualTo(4.0E18);

    // a real decimal input in the other partial flips the result back to a BigDecimal
    final SQLFunctionAverage decimal = new SQLFunctionAverage();
    decimal.config(new Object[] { "n" });
    decimal.execute(null, null, null, new Object[] { new BigDecimal("1.5") }, null);
    overflowed.mergePartial(decimal);
    assertThat(overflowed.getResult()).isInstanceOf(BigDecimal.class);
  }

  // ---- #8976: hardwired aggregate shortcuts keep the projection around the aggregate ----
  /*
   * The count(*) and min()/max() shortcuts that answer a whole-type aggregate without reading records dropped the arithmetic or
   * the modifier around the aggregate.
   */

  private void hardwiredAggregateSetup() {
    for (final String type : new String[] { "Plain", "Indexed" }) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".i INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".s STRING");
    }
    database.command("sql", "CREATE INDEX ON Indexed (s) NOTUNIQUE");
    database.transaction(() -> {
      for (final String type : new String[] { "Plain", "Indexed" }) {
        database.newDocument(type).set("i", 10, "s", "abc").save();
        database.newDocument(type).set("i", 20, "s", "z").save();
        database.newDocument(type).set("s", "hello").save();
      }
    });
  }

  private Object single(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().getProperty("v");
    }
  }

  /** Regression test for issue #8976. */
  @Test
  void countStarWithArithmetic() {
    hardwiredAggregateSetup();
    assertThat(((Number) single("SELECT count(*) + 1 AS v FROM Plain")).longValue()).isEqualTo(4L);
    assertThat(((Number) single("SELECT count(*) * 10 AS v FROM Plain")).longValue()).isEqualTo(30L);
    assertThat(((Number) single("SELECT count(*) + 1 AS v FROM Indexed")).longValue()).isEqualTo(4L);
    assertThat(((Number) single("SELECT count(*) AS v FROM Plain")).longValue()).isEqualTo(3L);
  }

  /** Regression test for issue #8976. */
  @Test
  void minMaxWithModifierOnIndexedProperty() {
    hardwiredAggregateSetup();
    for (final String type : new String[] { "Plain", "Indexed" }) {
      assertThat(((Number) single("SELECT max(s.length()) AS v FROM " + type)).intValue()).isEqualTo(5);
      assertThat(((Number) single("SELECT min(s.length()) AS v FROM " + type)).intValue()).isEqualTo(1);
      assertThat(single("SELECT max(s.toUpperCase()) AS v FROM " + type)).isEqualTo("Z");
    }
    assertThat(single("SELECT max(s) AS v FROM Indexed")).isEqualTo("z");
    assertThat(single("SELECT min(s) AS v FROM Indexed")).isEqualTo("abc");
  }

  // ---- #9281: sum() and avg() over a BYTE property ----

  /** Regression test for issue #9281: sum() and avg() over a BYTE property threw IllegalArgumentException (SQL and openCypher). */
  @Test
  void sumAvgMinMaxOverByte() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.b BYTE");
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE PROPERTY V.b BYTE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET b = 100");
      database.command("sql", "INSERT INTO T SET b = 50");
      database.command("sql", "CREATE VERTEX V SET b = 100");
      database.command("sql", "CREATE VERTEX V SET b = 50");
    });

    assertThat(one("sql", "SELECT sum(b) AS r FROM T")).isEqualTo(150);
    assertThat(((Number) one("sql", "SELECT avg(b) AS r FROM T")).doubleValue()).isEqualTo(75.0);
    assertThat(((Number) one("sql", "SELECT min(b) AS r FROM T")).intValue()).isEqualTo(50);
    assertThat(((Number) one("sql", "SELECT max(b) AS r FROM T")).intValue()).isEqualTo(100);
    assertThat(((Number) one("opencypher", "MATCH (n:V) RETURN sum(n.b) AS r")).intValue()).isEqualTo(150);
    assertThat(((Number) one("opencypher", "MATCH (n:V) RETURN avg(n.b) AS r")).doubleValue()).isEqualTo(75.0);
    assertThat(((Number) one("opencypher", "MATCH (n:V) RETURN min(n.b) AS r")).intValue()).isEqualTo(50);
    assertThat(((Number) one("opencypher", "MATCH (n:V) RETURN max(n.b) AS r")).intValue()).isEqualTo(100);
  }

  private Object one(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      return rs.next().getProperty("r");
    }
  }

  /*
   * Regression test for issue #12696: {@code sum()} and {@code avg()} of a DOUBLE answered a different value on almost every run
   * of the same read query over unchanged data, once the type was cut in several parallel scan units. Every worker of the parallel
   * scan aggregates the units it happens to take into one partial, so which values were added together, and in which order,
   * depended on thread timing, and floating-point addition is not associative. The sequential scan answered yet another value.
   * <p>
   * The guarantee: the sum is the exact sum of the values, correctly rounded, so every run, parallel or sequential, SQL or
   * openCypher, answers the same value, and the average is that sum over the count.
   */
  private static final int ROWS = 20_000;

  private static final int RUNS = 25;

  private final List<Double> prices = new ArrayList<>();

  private void createParallelSumData() {
    // SMALL UNITS, SO EVEN THE ONE-BUCKET TYPE IS CUT IN SEVERAL OF THEM
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
    database.command("sql", "CREATE VERTEX TYPE Order8 BUCKETS 8");
    database.command("sql", "CREATE PROPERTY Order8.price DOUBLE");
    database.command("sql", "CREATE VERTEX TYPE Order1 BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Order1.price DOUBLE");
    database.command("sql", "CREATE VERTEX TYPE Cancel4 BUCKETS 4");
    database.command("sql", "CREATE PROPERTY Cancel4.d DOUBLE");

    final Random random = new Random(3);
    for (int i = 0; i < ROWS; i++)
      prices.add(Math.round((0.01 + random.nextDouble() * 99.98) * 100) / 100.0);

    database.transaction(() -> {
      for (final double price : prices) {
        database.newVertex("Order8").set("price", price).save();
        database.newVertex("Order1").set("price", price).save();
      }
      // VALUES THAT CANCEL: A RUNNING double TOTAL LOSES EVERY SMALL VALUE ADDED WHILE A 1e300 IS IN IT
      final double[] cancelling = { 1e300, 0.5, -1e300, 0.25, 1e300, -0.125, -1e300, 2.0 };
      for (int i = 0; i < 4_000; i++)
        database.newVertex("Cancel4").set("d", cancelling[i % cancelling.length]).save();
    });
  }

  // Regression: #12696
  @Test
  void sqlSumAndAvgAnswerTheSameValueOnEveryRun() {
    createParallelSumData();
    final double exactSum = exactSum(prices);
    for (final String type : new String[] { "Order8", "Order1" }) {
      assertThat(planOf("sql", "SELECT sum(price) AS v FROM " + type)).contains("(parallel");

      assertThat(distinctAnswers("sql", "SELECT sum(price) AS v FROM " + type)).as(type).containsExactly(exactSum);
      assertThat(distinctAnswers("sql", "SELECT avg(price) AS v FROM " + type)).as(type).containsExactly(exactSum / ROWS);

      assertThat(sequentialAnswer("sql", "SELECT sum(price) AS v FROM " + type)).as(type).isEqualTo(exactSum);
      assertThat(sequentialAnswer("sql", "SELECT avg(price) AS v FROM " + type)).as(type).isEqualTo(exactSum / ROWS);
    }
  }

  // Regression: #12696
  @Test
  void cypherSumAndAvgAnswerTheSameValueOnEveryRun() {
    createParallelSumData();
    final double exactSum = exactSum(prices);
    for (final String type : new String[] { "Order8", "Order1" }) {
      final String sum = "MATCH (o:" + type + ") RETURN sum(o.price) AS v";
      final String avg = "MATCH (o:" + type + ") RETURN avg(o.price) AS v";
      assertThat(planOf("opencypher", sum)).contains("(parallel");

      assertThat(distinctAnswers("opencypher", sum)).as(type).containsExactly(exactSum);
      assertThat(distinctAnswers("opencypher", avg)).as(type).containsExactly(exactSum / ROWS);

      assertThat(sequentialAnswer("opencypher", sum)).as(type).isEqualTo(exactSum);
      assertThat(sequentialAnswer("opencypher", avg)).as(type).isEqualTo(exactSum / ROWS);
    }
  }

  // Regression: #12696
  @Test
  void cancellingValuesSumToTheirExactTotal() {
    createParallelSumData();
    // 500 TIMES (0.5 + 0.25 - 0.125 + 2.0): THE 1e300 CANCEL OUT
    final double expected = 500 * 2.625;
    assertThat(distinctAnswers("sql", "SELECT sum(d) AS v FROM Cancel4")).containsExactly(expected);
    assertThat(distinctAnswers("opencypher", "MATCH (c:Cancel4) RETURN sum(c.d) AS v")).containsExactly(expected);
    assertThat(distinctAnswers("sql", "SELECT avg(d) AS v FROM Cancel4")).containsExactly(expected / 4_000);
    assertThat(distinctAnswers("opencypher", "MATCH (c:Cancel4) RETURN avg(c.d) AS v")).containsExactly(expected / 4_000);
    assertThat(sequentialAnswer("sql", "SELECT sum(d) AS v FROM Cancel4")).isEqualTo(expected);
  }

  // Regression: #12696
  @Test
  void groupedSumsAnswerTheSameValueOnEveryRun() {
    createParallelSumData();
    // A GROUP BY MERGES THE WORKERS' GROUPS, NOT ONE TOTAL: THE SAME GUARANTEE PER GROUP
    final String query = "SELECT (price * 100 % 7) AS g, sum(price) AS s, avg(price) AS a FROM Order8 GROUP BY g ORDER BY g";
    final Set<String> answers = new LinkedHashSet<>();
    for (int i = 0; i < RUNS; i++)
      answers.add(rows("sql", query));
    assertThat(answers).hasSize(1);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
    try {
      assertThat(rows("sql", query)).isEqualTo(answers.iterator().next());
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);
    }
  }

  /** The exact sum of the values, correctly rounded to a double. */
  private static double exactSum(final List<Double> values) {
    BigDecimal sum = BigDecimal.ZERO;
    for (final double value : values)
      sum = sum.add(new BigDecimal(value));
    return sum.doubleValue();
  }

  private Set<Double> distinctAnswers(final String language, final String query) {
    final Set<Double> answers = new LinkedHashSet<>();
    for (int i = 0; i < RUNS; i++)
      try (final ResultSet rs = database.query(language, query)) {
        answers.add(rs.next().<Number>getProperty("v").doubleValue());
      }
    return answers;
  }

  private double sequentialAnswer(final String language, final String query) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, false);
    try (final ResultSet rs = database.query(language, query)) {
      return rs.next().<Number>getProperty("v").doubleValue();
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);
    }
  }

  private String rows(final String language, final String query) {
    final StringBuilder sb = new StringBuilder();
    try (final ResultSet rs = database.query(language, query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        for (final String p : row.getPropertyNames())
          sb.append(p).append('=').append(row.<Object>getProperty(p)).append(';');
        sb.append('\n');
      }
    }
    return sb.toString();
  }

  private String planOf(final String language, final String query) {
    try (final ResultSet rs = database.query(language, "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  // ---- an aggregate outside an aggregation (INSERT or UPDATE SET value) answered only its per-row step, so median(), percentile(),
  // variance(), stddev() and concat() stored null

  // Regression: #15024
  @Test
  void anAggregateInAWriteStoresTheValueSelectWithoutFromAnswers() {
    createWriteTarget();
    assertThat(insertedValue("median([1, 2, 3])")).isEqualTo(2.0);
    assertThat(insertedValue("percentile([1, 2, 3], 0.5)")).isEqualTo(2.0);
    // the SAMPLE variance and standard deviation of 1, 2, 3: sum((x - 2)^2) / (n - 1) = 2 / 2
    assertThat(insertedValue("variance([1, 2, 3])")).isEqualTo(1.0);
    assertThat(insertedValue("stddev([1, 2, 3])")).isEqualTo(1.0);
    assertThat(insertedValue("concat('a')")).isEqualTo("a");

    // the five above stored null; the others already stored their value and must keep storing the same one
    for (final String function : List.of("median([1, 2, 3])", "percentile([1, 2, 3], 0.5, 1.0)", "variance([1, 2, 3])",
        "stddev([1, 2, 3])", "concat('a')", "sum(5)", "sum(1, 2)", "count(*)", "avg([1, 2, 3])", "min([3, 1])", "max(3, 1)",
        "mode([1, 1, 2])", "list(1)")) {
      final Object selected = selectedValue(function);
      assertThat(selected).as("SELECT " + function).isNotNull();
      assertThat(insertedValue(function)).as("INSERT " + function).isEqualTo(selected);
    }
  }

  // Regression: #15024
  @Test
  void anAggregateInAnUpdateStoresItsValue() {
    createWriteTarget();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO D SET id = 1").close();
      database.command("sql", "UPDATE D SET w = median([4, 5, 6])").close();
    });
    try (final ResultSet rs = database.query("sql", "SELECT w FROM D WHERE id = 1")) {
      assertThat(rs.next().<Object>getProperty("w")).isEqualTo(5.0);
    }
  }

  // Regression: #15024
  @Test
  void anAggregateOutsideAnAggregationInAReadAnswersItsValue() {
    createWriteTarget();
    database.transaction(() -> database.command("sql", "INSERT INTO D SET id = 1").close());

    // the same evaluation path, reached by a per-row LET and by a condition, answered null as well
    try (final ResultSet rs = database.query("sql", "SELECT $m AS m FROM D LET $m = median([1, 2, 3])")) {
      assertThat(rs.next().<Object>getProperty("m")).isEqualTo(2.0);
    }
    try (final ResultSet rs = database.query("sql", "SELECT id FROM D WHERE percentile([1, 2, 3], 0.5) = 2")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Integer>getProperty("id")).isEqualTo(1);
    }
  }

  private void createWriteTarget() {
    database.transaction(() -> database.command("sql", "CREATE DOCUMENT TYPE D"));
  }

  private Object selectedValue(final String function) {
    try (final ResultSet rs = database.query("sql", "SELECT " + function + " AS v")) {
      return rs.next().getProperty("v");
    }
  }

  private Object insertedValue(final String function) {
    final Object[] stored = new Object[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "INSERT INTO D SET v = " + function)) {
        stored[0] = rs.next().getProperty("v");
      }
    });
    return stored[0];
  }
}
