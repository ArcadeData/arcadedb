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
import com.arcadedb.exception.HeapLimitExceededException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The values expressions build inside one row are held to the query heap budget and the element cap, as the rows the steps
 * buffer are.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ExpressionValueHeapLimitTest extends TestHelper {
  // 'a' doubled 16 times: 64K characters
  private static final String TEXT_64K = "reduce(s = 'a', j IN range(1, 16) | s + s)";
  // 'a' doubled 23 times: 8M characters
  private static final String TEXT_8M  = "reduce(s = 'a', j IN range(1, 23) | s + s)";

  @BeforeEach
  void lowLimits() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(32L);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 100_000);
  }

  @AfterEach
  void restoreLimits() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "RETURN size(reduce(s = 'a', j IN range(1, 26) | s + s)) AS n",
      "RETURN size(reduce(s = 'a', j IN range(1, 26) | s || s)) AS n",
      "RETURN size(reduce(l = [0], j IN range(1, 20) | l + l)) AS n",
      "RETURN size(reduce(l = [0], j IN range(1, 20) | l || l)) AS n",
      "RETURN size([i IN range(1, 1000) | " + TEXT_64K + "]) AS n",
      "RETURN size([i IN range(1, 1000) | range(1, 20) + " + TEXT_64K + "]) AS n",
      "UNWIND range(1, 1000) AS i RETURN size([x IN collect(i) | " + TEXT_64K + "]) AS n",
      "RETURN size([x IN range(1, 200000) | x]) AS n",
      "RETURN size(reduce(l = [], i IN range(1, 1000) | l + (" + TEXT_64K + " + toString(i)))) AS n",
      "RETURN allReduce(l = [], i IN range(1, 1000) | l + (" + TEXT_64K + " + toString(i)), true) AS n",
      "RETURN size([" + TEXT_8M + " + '1', " + TEXT_8M + " + '2', " + TEXT_8M + " + '3', " + TEXT_8M + " + '4', " + TEXT_8M
          + " + '5']) AS n",
      "RETURN size(replace(text.lpad('', 100000, 'a'), 'a', text.lpad('', 1000, 'b'))) AS n",
      "RETURN size(text.replace(text.lpad('', 100000, 'a'), 'a', text.lpad('', 1000, 'b'))) AS n",
      "RETURN size(text.regexReplace(text.lpad('', 100000, 'a'), 'a', text.lpad('', 1000, 'b'))) AS n",
      "RETURN size(text.join([i IN range(1, 1000) | 'x'], text.lpad('', 100000, 'b'))) AS n",
      "RETURN size(text.slug(text.join([i IN range(1, 50000) | '-a'], ''), text.lpad('', 1000, 'b'))) AS n",
      "WITH text.lpad('', 10000000, 'a') AS s RETURN size(text.format('%s%s%s%s', [s, s, s, s])) AS n",
      "RETURN size(reduce(l = [0], i IN range(1, 40) | coll.unionAll(l, l))) AS n",
      "RETURN size(coll.flatten(reduce(l = [0], i IN range(1, 40) | [l, l]), -1)) AS n",
      "RETURN size(convert.toJson(reduce(l = [0], i IN range(1, 40) | [l, l]))) AS n"
  })
  void openCypherRefusesAValueLargerThanTheLimits(final String query) {
    assertRefused("opencypher", query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT $l26.length() AS n LET $l0 = 'a'" + "#CHAIN_PLUS_26",
      "SELECT $l20.size() AS n LET $l0 = [1]" + "#CHAIN_PLUS_20",
      "SELECT $l20.size() AS n LET $l0 = [1]" + "#CHAIN_PIPE_20",
      "SELECT $l26.length() AS n LET $l0 = 'a'" + "#CHAIN_APPEND_26",
      "SELECT $l26.length() AS n LET $l0 = 'a'" + "#CHAIN_PREFIX_26",
      "SELECT $l26.length() AS n LET $l0 = 'a'" + "#CHAIN_FORMAT_26"
  })
  void sqlRefusesAChainOfVariablesLargerThanTheLimits(final String template) {
    final String[] parts = template.split("#CHAIN_");
    final String[] chain = parts[1].split("_");
    final StringBuilder query = new StringBuilder(parts[0]);
    for (int i = 1; i <= Integer.parseInt(chain[1]); i++) {
      final String previous = "$l" + (i - 1);
      query.append(", $l").append(i).append(" = ").append(switch (chain[0]) {
        case "PLUS" -> previous + " + " + previous;
        case "PIPE" -> previous + " || " + previous;
        case "APPEND" -> previous + ".append(" + previous + ")";
        case "PREFIX" -> previous + ".prefix(" + previous + ")";
        default -> "format('%s%s', " + previous + ", " + previous + ")";
      });
    }
    assertRefused("sql", query.toString());
  }

  @Test
  void sqlScriptRefusesVariablesThatTogetherAreLargerThanTheBudget() {
    final StringBuilder script = new StringBuilder("LET s = 'a';");
    for (int i = 0; i < 22; i++)
      script.append("LET s = $s + $s;");
    // each is 4M characters, under the budget on its own
    for (int i = 0; i < 10; i++)
      script.append("LET v").append(i).append(" = $s + '").append(i).append("';");
    script.append("RETURN $v9.length();");
    assertRefused("sqlscript", script.toString());
  }

  @Test
  void sqlScriptReassigningAVariableHoldsOnlyItsLastValue() {
    final StringBuilder script = new StringBuilder("LET s = 'a';");
    for (int i = 0; i < 22; i++)
      script.append("LET s = $s + $s;");
    for (int i = 0; i < 20; i++)
      script.append("LET v = $s + '").append(i).append("';");
    script.append("RETURN $v.length();");

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sqlscript", script.toString())) {
        assertThat(rs.next().<Number>getProperty("value").intValue()).isEqualTo((1 << 22) + 2);
      }
    });
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void asJsonAndAsStringRefuseANestedValueThatExpandsPastTheLimits() {
    final StringBuilder query = new StringBuilder(" AS n LET $l0 = [1]");
    for (int i = 1; i <= 40; i++)
      query.append(", $l").append(i).append(" = [$l").append(i - 1).append(", $l").append(i - 1).append(']');
    assertRefused("sql", "SELECT $l40.asJSON()" + query);
    assertRefused("sql", "SELECT $l40.asString()" + query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "RETURN size(coll.insert(range(1, 100000), 0, 1)) AS n",
      "RETURN size(coll.insertAll(range(1, 60000), 0, range(1, 60000))) AS n",
      "RETURN size(map.flatten(reduce(m = {a: 1}, i IN range(1, 40) | {l: m, r: m}))) AS n",
      "WITH text.lpad('', 10000000, 'a') AS s RETURN size(convert.toJson([s, s, s, s])) AS n"
  })
  void openCypherFunctionsRefuseAnAnswerLargerThanTheLimits(final String query) {
    assertRefused("opencypher", query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT :text.replace('a', :piece) AS n",
      "SELECT :texts.join(:piece) AS n",
      "SELECT [:text + '1', :text + '2', :text + '3', :text + '4', :text + '5', :text + '6', :text + '7', :text + '8'] AS n",
      "SELECT :values || :values AS n",
      "SELECT :values + :values AS n",
      "SELECT {'a': :text + '1', 'b': :text + '2', 'c': :text + '3', 'd': :text + '4', 'e': :text + '5', 'f': :text + '6', 'g': :text + '7', 'h': :text + '8'} AS n"
  })
  void sqlRefusesAValueLargerThanTheLimits(final String query) {
    final List<String> texts = new ArrayList<>();
    for (int i = 0; i < 50_000; i++)
      texts.add("x");
    final List<Integer> values = new ArrayList<>();
    for (int i = 0; i < 60_000; i++)
      values.add(i);
    final Map<String, Object> parameters = Map.of("text", "a".repeat(5_000_000), "piece", "b".repeat(1000), "texts", texts,
        "values", values);

    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("sql", query, parameters)) {
        rs.next();
      }
    }).as(query).hasStackTraceContaining(HeapLimitExceededException.class.getSimpleName());
  }

  @Test
  void sqlUpdateRefusesAnAppendLargerThanTheLimits() {
    database.command("sql", "CREATE DOCUMENT TYPE Holder");
    database.transaction(() -> database.newDocument("Holder").set("text", "a".repeat(1_000_000)).save());
    // Only the expression is measured: the transaction that holds its value has to fit the budget too
    final Object budget = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValue();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);
    for (int i = 0; i < 4; i++)
      database.transaction(() -> database.command("sql", "UPDATE Holder SET text += text"));
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);
    assertRefused("sql", "UPDATE Holder SET text += text + text");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "RETURN size(text.replace(text.lpad('', 100000, 'a'), '(a{1000})', text.join([i IN range(1, 1000) | '$1'], ''))) AS n",
      "RETURN size(text.regexReplace(text.lpad('', 10000000, 'a'), '(a+)', '$1$1$1$1$1$1$1$1$1$1$1')) AS n",
      "WITH text.lpad('', 10000000, 'a') AS s RETURN size(convert.toJson({a: s, b: s, c: s, d: s})) AS n",
      "RETURN size(coll.unionAll(range(1, 60000), range(1, 60000))) AS n"
  })
  void openCypherRefusesAReplacementOrListLargerThanTheLimits(final String query) {
    assertRefused("opencypher", query);
  }

  @Test
  void replacementsKeepTheirMeaning() {
    assertThat(text("RETURN text.replace('abc', '(?<middle>b)', '[${middle}]') AS n")).isEqualTo("a[b]c");
    assertThat(text("RETURN text.regexReplace('abc', '(?<middle>b)', '${middle}${middle}') AS n")).isEqualTo("abbc");
    // an empty match is never placed between the two halves of a surrogate pair
    assertThat(text("RETURN text.replace('a\uD83D\uDE00', '', '-') AS n")).isEqualTo("-a-\uD83D\uDE00-");
    for (final String replacement : new String[] { "$", "\\\\" }) {
      assertThatThrownBy(() -> text("RETURN text.replace('abc', 'b', '" + replacement + "') AS n"))
          .hasStackTraceContaining("text.replace() cannot apply the replacement");
      assertThatThrownBy(() -> text("RETURN text.regexReplace('abc', 'b', '" + replacement + "') AS n"))
          .hasStackTraceContaining("text.regexReplace() cannot apply the replacement");
    }
  }

  private String text(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("n");
    }
  }

  @Test
  void theLengthOfOneTextIsBoundedWithoutABudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);
    assertRefused("opencypher", "RETURN size(reduce(s = 'a', j IN range(1, 28) | s + s)) AS n");
  }

  @Test
  void valuesWithinTheLimitsAreBuiltAsBefore() {
    assertThat(number("opencypher", "RETURN size('a' + 'b' + [1, 2][0]) AS n")).isEqualTo(3);
    assertThat(number("opencypher", "RETURN size(reduce(s = 'a', j IN range(1, 20) | s + s)) AS n")).isEqualTo(1 << 20);
    assertThat(number("opencypher", "RETURN size([x IN range(1, 90000) | x]) AS n")).isEqualTo(90_000);
    assertThat(number("opencypher", "RETURN size(reduce(l = [], x IN range(1, 20000) | l + x)) AS n")).isEqualTo(20_000);
    assertThat(number("opencypher", "RETURN size(reduce(l = [], x IN range(1, 20000) | x + l)) AS n")).isEqualTo(20_000);
    assertThat(number("opencypher", "RETURN reduce(t = 0, x IN range(1, 100000) | t + x) AS n")).isEqualTo((int) 5_000_050_000L);
    // a value that holds the previous one twice at every step is in memory once
    assertThat(number("opencypher", "RETURN size(reduce(l = [0], i IN range(1, 40) | [l, l])) AS n")).isEqualTo(2);
    // one text of 1M characters shared by every element is in memory once
    assertThat(number("opencypher",
        "WITH text.lpad('', 1000000, 'a') AS s RETURN size([x IN range(1, 1000) | s]) AS n")).isEqualTo(1000);
    assertThat(number("opencypher", "RETURN size(text.replace('abcabc', 'b(c)', '$1$1')) AS n")).isEqualTo(6);
    assertThat(number("opencypher", "RETURN size(text.regexReplace('aaaa', 'a', 'xy')) AS n")).isEqualTo(8);
    assertThat(number("opencypher", "RETURN size(coll.flatten([[1], [2, [3]]], -1)) AS n")).isEqualTo(3);
    assertThat(number("sql", "SELECT $b.length() AS n LET $a = 'abc', $b = $a + $a")).isEqualTo(6);
    assertThat(number("sql", "SELECT $b.size() AS n LET $a = [1, 2], $b = $a || $a")).isEqualTo(4);

    final List<Integer> values = new ArrayList<>();
    for (int i = 0; i < 50_000; i++)
      values.add(i);
    try (final ResultSet rs = database.query("sql", "SELECT $b.size() AS n LET $b = :values + :values",
        Map.of("values", values))) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(100_000);
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  private int number(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      return rs.next().<Number>getProperty("n").intValue();
    }
  }

  private void assertRefused(final String language, final String query) {
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command(language, query)) {
        while (rs.hasNext())
          rs.next();
      }
    })).as(query).hasStackTraceContaining(HeapLimitExceededException.class.getSimpleName());
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }
}
