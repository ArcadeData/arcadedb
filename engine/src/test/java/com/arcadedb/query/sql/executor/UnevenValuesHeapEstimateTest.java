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

import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The estimate of the heap a query holds counts a large value wherever it is: after small ones in a list, in a row that follows small
 * rows, nested in the values of a literal that is still being built.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class UnevenValuesHeapEstimateTest extends TestHelper {
  private static final int    LARGE   = 1_000_000;
  // 1M characters, a text of its own for each evaluation
  private static final String TEXT_1M = "(text.lpad('', 1000000, 'a') + toString(i))";

  @BeforeEach
  void lowBudget() {
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(32L);
  }

  @AfterEach
  void restoreBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  @Test
  void aLargeElementIsCountedAtAnyPosition() {
    for (final int position : new int[] { 0, 15, 16, 17, 40, 99 }) {
      final List<Object> list = new ArrayList<>(Collections.nCopies(100, 1L));
      list.set(position, "x".repeat(LARGE));
      final Map<String, Object> map = new LinkedHashMap<>();
      for (int i = 0; i < 100; i++)
        map.put("k" + i, list.get(i));

      for (final Object value : new Object[] { list, list.toArray(), map, List.of(1, List.of(2, List.of(3, List.of(4, list)))) })
        assertThat(HeapEstimator.estimate(value)).as("%s, position %d", value.getClass().getSimpleName(), position)
            .isBetween((long) LARGE, LARGE + 20_000L);
    }
  }

  @Test
  void aLargeElementIsCountedBelowTheDepthOfARecursion() {
    Object nested = "x".repeat(LARGE);
    for (int i = 0; i < 10_000; i++)
      nested = new ArrayList<>(List.of(0L, nested));

    assertThat(HeapEstimator.estimate(nested)).isBetween((long) LARGE, LARGE + 10_000L * 200);
  }

  @Test
  void aLargeRowIsChargedAmongSmallOnes() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1024L);
    final OperationHeapLimit limit = OperationHeapLimit.of(new BasicCommandContext(), "ORDER BY");
    long expected = 0L;
    for (int i = 1; i <= 1_000; i++) {
      final Object element = i > 64 && i % 16 != 0 ? new byte[10_000] : "x";
      expected += HeapEstimator.estimate(element) + HeapEstimator.REFERENCE_BYTES;
      limit.add(i, element);
    }
    assertThat(limit.getChargedBytes()).isEqualTo(expected);
    limit.release();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "RETURN size(COLLECT { UNWIND range(1, 100) AS i RETURN range(1, 20) + " + TEXT_1M + " }) AS n",
      "RETURN size(COLLECT { UNWIND range(1, 200) AS i RETURN CASE WHEN i <= 64 OR i % 16 = 0 THEN 'a' ELSE " + TEXT_1M + " END }) AS n",
      "UNWIND range(1, 100) AS i RETURN size(collect(range(1, 20) + " + TEXT_1M + ")) AS n",
      "UNWIND range(1, 100) AS i WITH i, range(1, 20) + " + TEXT_1M + " AS l RETURN size(l) AS n ORDER BY i",
      "UNWIND range(1, 100) AS i WITH i, range(1, 20) + " + TEXT_1M + " AS l ORDER BY i RETURN size(l) AS n",
      "UNWIND range(1, 100) AS i WITH i, [1, [2, [3, [4, [5, [6, " + TEXT_1M + "]]]]]] AS l ORDER BY i RETURN size(l) AS n"
  })
  void openCypherRefusesLargeValuesAfterSmallOnes(final String query) {
    assertRefused("opencypher", query, Map.of());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SELECT list(:small || [:text + i]) AS n FROM Item",
      "SELECT i, :small || [:text + i] AS l FROM Item ORDER BY i",
      "SELECT $c.size() AS n FROM Item LET $a = :small || [:many || [:text + i, :text + i, :text + i, :text + i, :text + i, :text + i, "
          + ":text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, "
          + ":text + i, :text + i, :text + i]], $c = :small || [:text + i, :text + i, :text + i, :text + i, :text + i, :text + i, "
          + ":text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i, :text + i]"
  })
  void sqlRefusesLargeValuesAfterSmallOnes(final String query) {
    createItems();
    assertRefused("sql", query, Map.of("small", Collections.nCopies(20, 1), "many", Collections.nCopies(300, 1), "text", "a".repeat(LARGE)));
  }

  /** Each value is under the budget on its own, and dropped by the function around the literal: only the literal holds them together. */
  @ParameterizedTest
  @ValueSource(strings = { "[%s]", "[[%s]]", "{a: %s}", "[1, {a: 1, b: [%s]}]", "[x IN [1, 2] | %s + toString(x)]" })
  void openCypherChargesTheValuesOfALiteralWhileItIsBuilt(final String value) {
    final StringBuilder list = new StringBuilder("UNWIND [1] AS i RETURN size([");
    final StringBuilder map = new StringBuilder("UNWIND [1] AS i RETURN size(keys({");
    for (int i = 0; i < 40; i++) {
      final String item = value.formatted("(" + TEXT_1M + " + '" + i + "')");
      list.append(i == 0 ? "" : ", ").append(item);
      map.append(i == 0 ? "" : ", ").append('k').append(i).append(": ").append(item);
    }
    assertRefused("opencypher", list + "]) AS n", Map.of());
    assertRefused("opencypher", map + "})) AS n", Map.of());
  }

  @ParameterizedTest
  @ValueSource(strings = { "[:text + '%d']", "{'a': :text + '%d'}", "[1, [2, [:text + '%d']]]" })
  void sqlChargesTheValuesOfALiteralWhileItIsBuilt(final String value) {
    final StringBuilder list = new StringBuilder("SELECT [");
    final StringBuilder map = new StringBuilder("SELECT {");
    for (int i = 0; i < 40; i++) {
      list.append(i == 0 ? "" : ", ").append(value.formatted(i));
      map.append(i == 0 ? "" : ", ").append("'k").append(i).append("': ").append(value.formatted(i));
    }
    final Map<String, Object> parameters = Map.of("text", "a".repeat(LARGE));
    assertRefused("sql", list + "].size() AS n", parameters);
    assertRefused("sql", map + "}.size() AS n", parameters);
  }

  @Test
  void aLiteralIsRefusedBeforeItsLastValuesAreBuilt() {
    // the last value would fail in its own way
    final StringBuilder query = new StringBuilder("UNWIND [1] AS i RETURN size([");
    for (int i = 0; i < 40; i++)
      query.append('[').append(TEXT_1M).append(" + '").append(i).append("'], ");
    assertRefused("opencypher", query + "toInteger({a: 1})]) AS n", Map.of());
  }

  @Test
  void largeValuesTheRowsShareAreHeldOnce() {
    createItems();
    final List<Object> uneven = new ArrayList<>(Collections.nCopies(20, 1));
    uneven.add("a".repeat(LARGE));
    final Map<String, Object> parameters = Map.of("list", uneven);

    for (final String[] query : new String[][] { //
        { "opencypher", "UNWIND range(1, 1000) AS i WITH i, $list AS l ORDER BY i RETURN sum(size(l)) AS n" }, //
        { "opencypher", "UNWIND range(1, 1000) AS i WITH i, [i, $list] AS l ORDER BY i RETURN count(l) AS n" }, //
        { "opencypher", "UNWIND range(1, 1000) AS i RETURN size(collect({a: i, b: $list, c: [$list]})) AS n" }, //
        { "sql", "SELECT count(*) AS n FROM (SELECT i, $a AS a FROM Item LET $a = [i, :list] ORDER BY i)" }, //
        { "sql", "SELECT list([:list, i]).size() AS n FROM Item" } })
      try (final ResultSet rs = database.query(query[0], query[1], parameters)) {
        assertThat(rs.next().<Number>getProperty("n").intValue()).as(query[1]).isPositive();
      }
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @Test
  void aListCarriedByEveryRowIsMeasuredOnce() {
    final int[] walks = { 0 };
    final List<Object> carried = new ArrayList<>(Collections.nCopies(1_000, 1L)) {
      @Override
      public Object get(final int index) {
        if (index == 0)
          ++walks[0];
        return super.get(index);
      }
    };
    final BasicCommandContext context = new BasicCommandContext();
    for (int i = 0; i < 100; i++) {
      final ExpressionHeapLimit limit = ExpressionHeapLimit.addToLiteral(null, context, "list literal", 1, List.of(carried), carried);
      limit.release();
    }
    assertThat(walks[0]).isEqualTo(1);

    // a literal that holds the previous one at every step is measured from it
    Object nested = carried;
    for (int i = 0; i < 5_000; i++) {
      final ExpressionHeapLimit limit = ExpressionHeapLimit.addToLiteral(null, context, "list literal", 1, List.of(nested), nested);
      nested = new ArrayList<>(List.of(nested));
      limit.completeLiteral(nested);
      limit.release();
    }
    assertThat(walks[0]).isLessThan(100);
    assertThat(context.getQueryHeapTracker().sizeOf(nested)).isBetween(1_000L * 32, 1_000L * 32 + 5_000L * 100);
  }

  /** The size of the JSON text of a string is known before it is written, whatever its characters take there. */
  @Test
  void aJsonTextIsRefusedBeforeItIsWritten() {
    final ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertThat(threads.isThreadAllocatedMemoryEnabled()).isTrue();
    final Map<String, Object> parameters = Map.of("text", "\u0001".repeat(10_000_000));
    // the first run loads the classes
    assertRefused("opencypher", "RETURN convert.toJson($text) AS n", parameters);

    final long before = threads.getCurrentThreadAllocatedBytes();
    assertRefused("opencypher", "RETURN convert.toJson($text) AS n", parameters);
    assertThat(threads.getCurrentThreadAllocatedBytes() - before).isLessThan(10_000_000L);
  }

  @Test
  void theSizeOfALiteralIncludesItsSmallValuesAndItsEntries() {
    final BasicCommandContext context = new BasicCommandContext();
    final List<Object> carried = new ArrayList<>(Collections.nCopies(1_000, 1L));
    final List<Object> list = new ArrayList<>();
    final Map<String, Object> map = new LinkedHashMap<>();
    ExpressionHeapLimit ofList = null;
    ExpressionHeapLimit ofMap = null;
    for (int i = 0; i < 40; i++) {
      final Object value = i == 39 ? carried : "x".repeat(1_000);
      list.add(value);
      ofList = ExpressionHeapLimit.addToLiteral(ofList, context, "list literal", 40, list, value);
      map.put("k" + i, value);
      ofMap = ExpressionHeapLimit.addToLiteral(ofMap, context, "map literal", 40, map, value);
    }
    ofList.completeLiteral(list);
    ofMap.completeLiteral(map);
    assertThat(context.getQueryHeapTracker().sizeOf(list)).isEqualTo(HeapEstimator.estimate(list));
    assertThat(context.getQueryHeapTracker().sizeOf(map)).isEqualTo(HeapEstimator.estimate(map));
    ofList.release();
    ofMap.release();
  }

  @ParameterizedTest
  @ValueSource(strings = { "sql", "opencypher" })
  void aLiteralIsNotRefusedForTheValuesItLetGo(final String language) {
    final boolean sql = "sql".equals(language);
    final StringBuilder query = new StringBuilder(sql ? "SELECT {" : "UNWIND [{a: 1}] AS m RETURN size(keys(m {");
    for (int i = 0; i < 60; i++)
      query.append(i == 0 ? "" : ", ").append(sql ? "'k': :text + '" : "k: $text + '").append(i).append('\'');
    query.append(sql ? "}.size() AS n" : "})) AS n");
    try (final ResultSet rs = database.query(language, query.toString(), Map.of("text", "a".repeat(LARGE)))) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(1);
    }
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @Test
  void aListHeldBesideTheOneThatHoldsItIsNotRefused() {
    final List<Object> child = new ArrayList<>(Collections.nCopies(700_000, 1L));
    final List<Object> parent = new ArrayList<>(Collections.nCopies(300, child));
    try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 2] AS i WITH [$parent, $child, i] AS l RETURN size(l) AS n",
        Map.of("parent", parent, "child", child))) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(3);
    }
  }

  /** With most of the budget held by other queries, or needed by the value that follows. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 5, 12, 18, 20 })
  void aListHeldBesideTheOneThatHoldsItIsCountedOnceWhateverTheRoomLeft(final int reservedMB) {
    // about 9MB
    final List<Object> child = new ArrayList<>(Collections.nCopies(300_000, 1L));
    final List<Object> parent = new ArrayList<>(Collections.nCopies(300, child));
    final long reserved = reservedMB * 1024L * 1024L;
    assertThat(QueryHeapBudget.tryReserve(reserved, QueryHeapBudget.getLimitBytes())).isTrue();
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND [1, 2] AS i WITH [$parent, $child, text.lpad('', 1000000, 'a') + toString(i)] AS l RETURN size(l) AS n",
        Map.of("parent", parent, "child", child))) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(3);
    } finally {
      QueryHeapBudget.release(reserved);
    }
  }

  /** The lists take 3MB: counted twice they are far from the budget, but not from what is left of it for the text that follows. */
  @Test
  void aSmallerListHeldBesideTheOneThatHoldsItLeavesItsRoomToTheNextValue() {
    final List<Object> child = new ArrayList<>(Collections.nCopies(100_000, 1L));
    final List<Object> parent = new ArrayList<>(Collections.nCopies(300, child));
    final long reserved = 25 * 1024L * 1024L;
    assertThat(QueryHeapBudget.tryReserve(reserved, QueryHeapBudget.getLimitBytes())).isTrue();
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND [1, 2] AS i WITH [$parent, $child, text.lpad('', 1500000, 'a') + toString(i)] AS l RETURN size(l) AS n",
        Map.of("parent", parent, "child", child))) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(3);
    } finally {
      QueryHeapBudget.release(reserved);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNWIND [1] AS i RETURN size([$p, [$p, i]]) AS n", "UNWIND [1] AS i RETURN size([$p, {a: [$p, i], b: $p}]) AS n",
      "UNWIND [1] AS i RETURN size(keys({a: $p, b: {c: [$p, i]}})) AS n",
      "UNWIND [1] AS i RETURN size([$p, [$p, text.lpad('', 1000000, 'a') + toString(i)]]) AS n" })
  void aValueALiteralAndTheOneInsideItBothHoldIsCountedOnce(final String query) {
    final long reserved = QueryHeapBudget.getReservedBytes();
    try (final ResultSet rs = database.query("opencypher", query, Map.of("p", List.of("x".repeat(20 * LARGE))))) {
      assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(2);
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(reserved);
  }

  @Test
  void theValuesOfALiteralInsideAnotherOneAddUpWithTheOnesAround() {
    // 20MB and then 15 of the literal inside, one more each time
    final StringBuilder query = new StringBuilder("UNWIND [1] AS i RETURN size([$p, [$p");
    for (int i = 0; i < 15; i++)
      query.append(", ").append(TEXT_1M).append(" + '").append(i).append('\'');
    assertRefused("opencypher", query + "]]) AS n", Map.of("p", List.of("x".repeat(20 * LARGE))));
  }

  @Test
  void aLargeListCarriedByEveryRowIsWalkedOnce() {
    final AtomicInteger walks = new AtomicInteger();
    // about 9MB of a budget of 32
    final List<Object> carried = new ArrayList<>(Collections.nCopies(300_000, 1L)) {
      @Override
      public Object get(final int index) {
        if (index == 0)
          walks.incrementAndGet();
        return super.get(index);
      }
    };
    final BasicCommandContext context = new BasicCommandContext();
    for (int i = 0; i < 100; i++) {
      final List<Object> literal = List.of(i, carried);
      final ExpressionHeapLimit limit = ExpressionHeapLimit.addToLiteral(null, context, "list literal", 2, literal, carried);
      limit.completeLiteral(literal);
      limit.release();
    }
    assertThat(walks.get()).isEqualTo(1);
  }

  @Test
  void theLineSeparatorsOfAJsonTextAreCountedAsTheyAreWritten() {
    for (final char separator : new char[] { '\u2028', '\u2029' })
      try (final ResultSet rs = database.query("opencypher", "RETURN size(convert.toJson($text)) AS n",
          Map.of("text", String.valueOf(separator).repeat(6_000_000)))) {
        assertThat(rs.next().<Number>getProperty("n").intValue()).isEqualTo(6_000_002);
      }
  }

  private void createItems() {
    database.command("sql", "CREATE DOCUMENT TYPE Item");
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.newDocument("Item").set("i", i).save();
    });
  }

  private void assertRefused(final String language, final String query, final Map<String, Object> parameters) {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query(language, query, parameters)) {
        while (rs.hasNext())
          rs.next();
      }
    }).as(query).hasStackTraceContaining(HeapLimitExceededException.class.getSimpleName()).hasStackTraceContaining("Query heap budget exceeded");
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }
}
