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
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Duplicate elimination and grouping over a list or a map that holds the same nested list or map at several positions.
 * <p>
 * Building the key of a row has to cost what the value holds in memory, whatever the clause that builds it
 * ({@code RETURN DISTINCT}, {@code WITH DISTINCT}, {@code UNION}, {@code collect(DISTINCT)}, {@code count(DISTINCT)} or a
 * grouping key), and rows that carry equal values must still collapse into one.
 * <p>
 * A value as deep as {@link #DEPTH} is also one the heap budget of the query refuses to buffer, as it counts the positions of the
 * value: what is asked of the clauses is that each of them gives that answer, or the one rows give, in the time the containers
 * take to read. The semantics of the keys are checked at {@link #SMALL_DEPTH}, where the budget allows the value.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherSharedNestedValueKeysTest extends TestHelper {
  /** Levels of nesting of the values that cannot be read position by position: each level holds the one below it at two positions. */
  private static final int DEPTH = 60;

  /** Levels of nesting of the values the heap budget of a query lets in. */
  private static final int SMALL_DEPTH = 10;

  /** A hang detector, not a latency bound: the queries it guards finish in milliseconds. */
  private static final long HANG_DETECTOR_SECONDS = 120;

  /** The bound a key built per container stays far under, and one built per position of the value would not. */
  private static final long TRIPWIRE_MS = 60_000;

  /** The clauses that bind {@code x<depth>} to a list holding the list of the level below twice, on every row read. */
  private static String sharedLists(final String seed, final int depth) {
    return sharedLists(seed, depth, "");
  }

  /** @param carried the variables the clauses carry along with the value, written as {@code "n, "} */
  private static String sharedLists(final String seed, final int depth, final String carried) {
    final StringBuilder builder = new StringBuilder("WITH ").append(carried).append(seed).append(" AS x0 ");
    for (int i = 1; i <= depth; i++)
      builder.append("WITH ").append(carried).append("[x").append(i - 1).append(", x").append(i - 1).append("] AS x").append(i).append(' ');
    return builder.toString();
  }

  /** The same, with a map holding the map of the level below under two names. */
  private static String sharedMaps(final String seed, final int depth) {
    final StringBuilder builder = new StringBuilder("WITH ").append(seed).append(" AS x0 ");
    for (int i = 1; i <= depth; i++)
      builder.append("WITH {left: x").append(i - 1).append(", right: x").append(i - 1).append("} AS x").append(i).append(' ');
    return builder.toString();
  }

  /** Alternates lists and maps, which is the shape a document read from a JSON payload has. */
  private static String sharedMixed(final String seed, final int depth) {
    final StringBuilder builder = new StringBuilder("WITH ").append(seed).append(" AS x0 ");
    for (int i = 1; i <= depth; i++) {
      final String below = "x" + (i - 1);
      if (i % 2 == 0)
        builder.append("WITH [").append(below).append(", ").append(below).append("] AS x").append(i).append(' ');
      else
        builder.append("WITH {a: ").append(below).append(", b: ").append(below).append("} AS x").append(i).append(' ');
    }
    return builder.toString();
  }

  /** What a query answered: its rows, or the refusal that ended it. */
  private record Outcome(List<Result> rows, Throwable failure) {
  }

  /** Runs {@code query} off the test thread and answers how it ended, failing when it does not end in time. */
  private Outcome run(final String query) {
    return run(query, false);
  }

  /** @param write whether the query writes: it then runs as a command, in a transaction that is committed when its rows are read */
  private Outcome run(final String query, final boolean write) {
    final ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
      final Thread thread = new Thread(runnable, "shared-nested-keys-test");
      thread.setDaemon(true);
      return thread;
    });
    try {
      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      final Callable<List<Result>> work = () -> {
        final List<Result> rows = new ArrayList<>();
        if (write)
          database.begin();
        try (final ResultSet resultSet = write ? database.command("opencypher", query) : database.query("opencypher", query)) {
          while (resultSet.hasNext())
            rows.add(resultSet.next());
        }
        if (write)
          database.commit();
        return rows;
      };
      final Future<List<Result>> future = executor.submit(work);
      try {
        final Outcome outcome = new Outcome(future.get(HANG_DETECTOR_SECONDS, TimeUnit.SECONDS), null);
        stopwatch.assertGaveUpWithin(TRIPWIRE_MS, "keying a value costs its containers, not the positions that hold them");
        return outcome;
      } catch (final TimeoutException e) {
        future.cancel(true);
        return fail("the query did not finish in " + HANG_DETECTOR_SECONDS + " seconds: " + query.substring(0, Math.min(80, query.length())));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return fail("interrupted");
      } catch (final ExecutionException e) {
        stopwatch.assertGaveUpWithin(TRIPWIRE_MS, "keying a value costs its containers, not the positions that hold them");
        return new Outcome(null, e.getCause());
      }
    } finally {
      executor.shutdownNow();
    }
  }

  private List<Result> rows(final String query) {
    final Outcome outcome = run(query);
    if (outcome.failure() != null)
      throw new AssertionError(outcome.failure());
    return outcome.rows();
  }

  /** The query ends with the {@code expected} rows, or is refused by the heap budget, which a value this deep exceeds. */
  private void assertEndsWithRowsOrRefusal(final String query, final int expected) {
    final Outcome outcome = run(query);
    if (outcome.failure() != null)
      assertThat(outcome.failure()).isInstanceOf(HeapLimitExceededException.class);
    else
      assertThat(outcome.rows()).hasSize(expected);
  }

  private long count(final String query) {
    final List<Result> rows = rows(query);
    assertThat(rows).hasSize(1);
    return ((Number) rows.get(0).getProperty("v")).longValue();
  }

  // ---------------------------------------------------------------------------- values too deep to be read leaf by leaf

  @Test
  void returnDistinctEndsOverDeepSharedLists() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", DEPTH) + "RETURN DISTINCT x" + DEPTH + " AS v", 1);
  }

  @Test
  void withDistinctEndsOverDeepSharedLists() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", DEPTH) + "WITH DISTINCT x" + DEPTH + " AS v RETURN v", 1);
  }

  @Test
  void returnDistinctEndsOverDeepSharedMaps() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedMaps("{k: 1}", DEPTH) + "RETURN DISTINCT x" + DEPTH + " AS v", 1);
  }

  @Test
  void returnDistinctEndsOverDeepSharedListsAndMaps() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedMixed("[1]", DEPTH) + "RETURN DISTINCT x" + DEPTH + " AS v", 1);
  }

  @Test
  void unionEndsOverDeepSharedLists() {
    final String branch = sharedLists("[1]", DEPTH) + "RETURN x" + DEPTH + " AS v ";
    assertEndsWithRowsOrRefusal(branch + "UNION " + branch + "UNION " + branch, 1);
  }

  @Test
  void collectDistinctEndsOverDeepSharedLists() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", DEPTH) + "RETURN size(collect(DISTINCT x" + DEPTH + ")) AS v", 1);
  }

  @Test
  void countDistinctEndsOverDeepSharedLists() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", DEPTH) + "RETURN count(DISTINCT x" + DEPTH + ") AS v", 1);
  }

  @Test
  void groupingKeyEndsOverDeepSharedLists() {
    assertEndsWithRowsOrRefusal("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", DEPTH) + "RETURN x" + DEPTH + " AS k, count(*) AS v", 1);
  }

  @Test
  void groupingOnTwoKeysEndsOverDeepSharedLists() {
    assertEndsWithRowsOrRefusal(
        "UNWIND [1, 2, 3] AS i " + sharedLists("[1]", DEPTH) + "RETURN x" + DEPTH + " AS k, x" + DEPTH + " AS l, count(*) AS v", 1);
  }

  @Test
  void returnDistinctEndsOverDeepSharedListsAfterALabelWrite() {
    // A label write makes the DISTINCT key the nodes by the identity they had before it, which reads the value again
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.transaction(() -> database.command("opencypher", "CREATE (:Node {name: 'a'})"));
    final String query = "MATCH (n:Node) SET n:Marked " + sharedLists("[1]", DEPTH, "n, ") + "RETURN DISTINCT n, x" + DEPTH + " AS v";
    final Outcome outcome = run(query, true);
    if (outcome.failure() != null)
      assertThat(outcome.failure()).isInstanceOf(HeapLimitExceededException.class);
    else
      assertThat(outcome.rows()).hasSize(1);
  }

  /** Lists too long to be counted at each position they take: the budget lets the value in, and the label write reads each list once. */
  @Test
  void returnDistinctEndsOverLongSharedListsAfterALabelWrite() {
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.transaction(() -> database.command("opencypher", "CREATE (:Node {name: 'a'})"));
    final StringBuilder query = new StringBuilder("MATCH (n:Node) SET n:Marked WITH n, [n] AS x0 ");
    for (int i = 1; i <= DEPTH; i++)
      query.append("WITH n, [y IN range(1, 20) | x").append(i - 1).append("] AS x").append(i).append(' ');
    final Outcome outcome = run(query + "RETURN DISTINCT n, x" + DEPTH + " AS v", true);
    if (outcome.failure() != null)
      assertThat(outcome.failure()).isInstanceOf(HeapLimitExceededException.class);
    else
      assertThat(outcome.rows()).hasSize(1);
  }

  @Test
  void aNodeInsideSharedListsFollowsItsLabelWrite() {
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.transaction(() -> database.command("opencypher", "CREATE (:Node {name: 'a'})"));
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (n:Node) WITH n, [n, {k: n}] AS x0 WITH n, [x0, x0] AS x1 WITH n, [x1, x1] AS x2 WITH n, [x2, x2] AS x3 "
              + "SET n:Marked RETURN labels(x3[1][1][1][0]) AS list, labels(x3[0][1][0][1].k) AS map, x3 AS v")) {
        final Result row = rs.next();
        assertThat(row.<List<String>>getProperty("list")).contains("Marked");
        assertThat(row.<List<String>>getProperty("map")).contains("Marked");
      }
    });
  }

  // ---------------------------------------------------------------------------- values the budget lets in: what the keys answer

  @Test
  void returnDistinctOverSharedLists() {
    assertThat(rows("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", SMALL_DEPTH) + "RETURN DISTINCT x" + SMALL_DEPTH + " AS v")).hasSize(1);
  }

  @Test
  void withDistinctOverSharedLists() {
    assertThat(rows("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", SMALL_DEPTH) + "WITH DISTINCT x" + SMALL_DEPTH + " AS v RETURN v")).hasSize(1);
  }

  @Test
  void returnDistinctOverSharedMaps() {
    assertThat(rows("UNWIND [1, 2, 3] AS i " + sharedMaps("{k: 1}", SMALL_DEPTH) + "RETURN DISTINCT x" + SMALL_DEPTH + " AS v")).hasSize(1);
  }

  @Test
  void returnDistinctOverSharedListsAndMaps() {
    assertThat(rows("UNWIND [1, 2, 3] AS i " + sharedMixed("[1]", SMALL_DEPTH) + "RETURN DISTINCT x" + SMALL_DEPTH + " AS v")).hasSize(1);
  }

  @Test
  void unionOverSharedLists() {
    final String branch = sharedLists("[1]", SMALL_DEPTH) + "RETURN x" + SMALL_DEPTH + " AS v ";
    assertThat(rows(branch + "UNION " + branch + "UNION " + branch)).hasSize(1);
  }

  @Test
  void collectDistinctOverSharedLists() {
    assertThat(count("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", SMALL_DEPTH) + "RETURN size(collect(DISTINCT x" + SMALL_DEPTH + ")) AS v"))
        .isEqualTo(1L);
  }

  @Test
  void countDistinctOverSharedLists() {
    assertThat(count("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", SMALL_DEPTH) + "RETURN count(DISTINCT x" + SMALL_DEPTH + ") AS v"))
        .isEqualTo(1L);
  }

  @Test
  void groupingKeyOverSharedLists() {
    final List<Result> rows = rows("UNWIND [1, 2, 3] AS i " + sharedLists("[1]", SMALL_DEPTH) + "RETURN x" + SMALL_DEPTH + " AS k, count(*) AS v");
    assertThat(rows).hasSize(1);
    assertThat(((Number) rows.get(0).getProperty("v")).longValue()).isEqualTo(3L);
  }

  @Test
  void groupingOnTwoKeysOverSharedLists() {
    final List<Result> rows = rows(
        "UNWIND [1, 2, 3] AS i " + sharedLists("[1]", SMALL_DEPTH) + "RETURN x" + SMALL_DEPTH + " AS k, x" + SMALL_DEPTH + " AS l, count(*) AS v");
    assertThat(rows).hasSize(1);
    assertThat(((Number) rows.get(0).getProperty("v")).longValue()).isEqualTo(3L);
  }

  @Test
  void valuesThatDifferDeepInsideStayApart() {
    // The leaf at the bottom is what tells the two values apart: each is one value, and two rows keep two values
    assertThat(rows("UNWIND [1, 2, 1, 2] AS i " + sharedLists("[i]", SMALL_DEPTH) + "RETURN DISTINCT x" + SMALL_DEPTH + " AS v")).hasSize(2);
    assertThat(rows("UNWIND [1, 2, 1, 2] AS i " + sharedLists("[i]", SMALL_DEPTH) + "RETURN x" + SMALL_DEPTH + " AS k, count(*) AS v"))
        .hasSize(2);
    assertThat(rows("UNWIND [1, 2, 1, 2] AS i " + sharedMaps("{k: i}", SMALL_DEPTH) + "RETURN DISTINCT x" + SMALL_DEPTH + " AS v")).hasSize(2);
  }

  @Test
  void returnDistinctOverSharedListsAfterALabelWrite() {
    database.command("sql", "CREATE VERTEX TYPE Node");
    database.transaction(() -> database.command("opencypher", "CREATE (:Node {name: 'a'})"));
    final Outcome outcome = run(
        "UNWIND [1, 2] AS i MATCH (n:Node) SET n:Marked " + sharedLists("[1]", SMALL_DEPTH, "n, ") + "RETURN DISTINCT n, x" + SMALL_DEPTH + " AS v",
        true);
    assertThat(outcome.failure()).isNull();
    assertThat(outcome.rows()).hasSize(1);
  }

  @Test
  void equalNumbersOfDifferentTypesDeepInsideAreOneValue() {
    // 1 and 1.0 are equal to Cypher's =, so the two lists are one value however deep the number sits
    final String first = sharedLists("[1]", SMALL_DEPTH) + "RETURN x" + SMALL_DEPTH + " AS v ";
    final String second = sharedLists("[1.0]", SMALL_DEPTH) + "RETURN x" + SMALL_DEPTH + " AS v ";
    assertThat(rows(first + "UNION " + second)).hasSize(1);
  }
}
