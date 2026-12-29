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
import com.arcadedb.database.Database.TRANSACTION_ISOLATION_LEVEL;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16288: an openCypher statement whose ORDER BY is answered from the order of an index serves a record at the position of the key
 * it holds, also when a commit moves the record to another key, or gives its slot to a new one, while the rows are pulled. The openCypher
 * side of {@code OrderedIndexReadReusedSlotTest} (#16020).
 * <p>
 * Item {@code i} (1 to {@link #ITEMS}) has {@code n = i * 10} and is large enough for the items to be on several pages, so that the first
 * batch of rows has not read the page of the ones in the middle.
 */
class CypherIndexOrderConcurrentCommitTest extends TestHelper {
  private static final int ITEMS  = 600;
  private static final int MIDDLE = ITEMS / 2;
  private static final int END    = ITEMS * 10;

  /** The plans that take the ORDER BY from an index. */
  private enum Shape {
    RANGE("MATCH (r:Job) WHERE r.n > 0", "r.n", "[index order"),
    TWO_BOUNDS("MATCH (r:Job) WHERE r.n > 0 AND r.n < 1000000", "r.n", "[index order"),
    NOT_NULL("MATCH (r:Job) WHERE r.n IS NOT NULL", "r.n", "[index order"),
    /** The vertices with no key come from a scan of the label. */
    WHOLE_LABEL("MATCH (r:Job)", "r.n", "null keys]"),
    /** The null keys the index holds are left out. */
    NOT_NULL_OF_NULLS("MATCH (r:Job) WHERE r.w IS NOT NULL", "r.w", "[index order"),
    /** The vertices with no key come from the index. */
    WHOLE_LABEL_OF_NULLS("MATCH (r:Job)", "r.w", "null keys from the index]"),
    COMPOSITE("MATCH (r:Job) WHERE r.c >= 0 AND r.d IS NOT NULL", "r.c %1$s, r.d", "[index order"),
    /** The index is of the super type, and holds the vertices of a sibling type too. */
    INHERITED("MATCH (r:Job) WHERE r.t > 0", "r.t", "[index order"),
    WITH("MATCH (r:Job) WHERE r.n > 0", "r.n", "[index order"),
    EDGE("MATCH (a:A)-[r:REL]->(b:B) WHERE r.n > 0", "r.n", "[in key order"),
    EDGE_UNDIRECTED("MATCH (a)-[r:REL]-(b) WHERE r.n > 0", "r.n", "[in key order");

    private final String match;
    private final String orderBy;
    private final String plan;

    Shape(final String match, final String orderBy, final String plan) {
      this.match = match;
      this.orderBy = orderBy;
      this.plan = plan;
    }

    private String cypher(final boolean asc, final String window) {
      final String direction = asc ? "ASC" : "DESC";
      final String order = " ORDER BY " + orderBy.formatted(direction) + " " + direction + " " + window;
      final String projection = "RETURN r.id AS id, r.n AS n";
      return this == WITH ? match + " WITH r" + order + " " + projection : match + " " + projection + order;
    }

    private boolean isEdge() {
      return this == EDGE || this == EDGE_UNDIRECTED;
    }

    private String type() {
      return isEdge() ? "REL" : "Job";
    }

    /** The rows a record makes. */
    private int rows() {
      return this == EDGE_UNDIRECTED ? 2 : 1;
    }
  }

  private static Stream<Arguments> reads() {
    final List<Arguments> reads = new ArrayList<>();
    for (final Shape shape : Shape.values())
      for (final boolean asc : new boolean[] { true, false })
        for (final TRANSACTION_ISOLATION_LEVEL level : TRANSACTION_ISOLATION_LEVEL.values())
          reads.add(Arguments.of(shape, asc, level));
    return reads.stream();
  }

  private static Stream<Arguments> directions() {
    return reads().filter(read -> read.get()[0] == Shape.RANGE || read.get()[0] == Shape.EDGE);
  }

  @ParameterizedTest
  @MethodSource("reads")
  void aRecordMovedAheadIsServedAtItsNewPosition(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    final int newN = asc ? MIDDLE * 10 + 1_005 : MIDDLE * 10 - 1_005;
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> move(shape, MIDDLE, newN));

    final List<Integer> expected = items();
    if (!readsEveryPageFirst(shape, asc, level))
      expected.set(MIDDLE - 1, newN);
    assertRows(shape, run, sorted(expected, asc));
  }

  /** A deleted record whose slot, and so whose RID, goes to a new one. */
  @ParameterizedTest
  @MethodSource("reads")
  void aRecordThatTookASlotIsServedAtItsOwnPosition(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    final int newN = asc ? END + 5 : 5;
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> replace(shape, MIDDLE, newN));

    final List<Integer> expected = items();
    if (!readsEveryPageFirst(shape, asc, level))
      expected.set(MIDDLE - 1, newN);
    assertRows(shape, run, sorted(expected, asc));
  }

  /** The record moved past the last row takes no place of another one: the right set of rows, not only the right order. */
  @ParameterizedTest
  @MethodSource("reads")
  void aLimitShorterThanTheRangeReturnsTheRightRows(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    final int limit = MIDDLE + 50;
    final Run run = read(shape, asc, level, "LIMIT " + limit * shape.rows(), () -> move(shape, MIDDLE, asc ? END + 5 : 5));

    final List<Integer> expected = items();
    if (!readsEveryPageFirst(shape, asc, level))
      expected.set(MIDDLE - 1, asc ? END + 5 : 5);
    assertRows(shape, run, sorted(expected, asc).subList(0, limit));
  }

  /** Its place has passed: it is not served, and every other record is. */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordMovedBehindIsNotServed(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    create(shape);
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> move(shape, MIDDLE, asc ? 5 : END + 5));

    final List<Integer> expected = items();
    expected.remove((Integer) (MIDDLE * 10));
    assertRows(shape, run, sorted(expected, asc));
  }

  /** A record served and then moved ahead is met again by the resumed read. */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordServedIsNotServedAgain(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    create(shape);
    final int first = asc ? 1 : ITEMS;
    final int end = asc ? END : 0;
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> {
      move(shape, first, end + (asc ? 7 : 3));
      move(shape, MIDDLE, end + 5);
    });

    final List<Integer> expected = items();
    expected.set(MIDDLE - 1, end + 5);
    assertRows(shape, run, sorted(expected, asc));
  }

  /** The rows a SKIP passes over, counted from their index entries, are rows served. */
  @ParameterizedTest
  @MethodSource("reads")
  void aRecordSkippedIsNotServedLater(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    create(shape);
    final int skipped = asc ? 3 : ITEMS - 2;
    final int end = asc ? END : 0;
    // beyond the rows the steps of the plan have read when they answer the first one: up to 300 with a WITH that skips
    final int later = asc ? 500 : 100;
    final Run run = read(shape, asc, level, "SKIP " + 10 * shape.rows() + " LIMIT 2000", () -> {
      move(shape, skipped, end + (asc ? 7 : 3));
      move(shape, later, end + 5);
    });

    final List<Integer> expected = items();
    if (!readsEveryPageFirst(shape, asc, level))
      expected.set(later - 1, end + 5);
    assertRows(shape, run, sorted(expected, asc).subList(10, ITEMS));
  }

  /** The read is resumed in the middle of the entries of one key: each of them once. */
  @ParameterizedTest
  @MethodSource("directions")
  void equalKeysAreServedOnce(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    create(shape);
    // 6 keys of 100 records each
    database.transaction(() -> database.command("sql",
        "UPDATE " + shape.type() + " SET n = 2 + ((id - 1) / 100).asInteger() WHERE n > 0"));
    final int ahead = asc ? 50 : 1;
    final int[] moved = { 310, 333, 350, 377, 390 };
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> {
      for (final int id : moved)
        move(shape, id, ahead);
    });

    assertThat(run.ids).doesNotHaveDuplicates().hasSize(ITEMS);
    assertThat(run.ns).isEqualTo(sorted(run.ns, asc));
    assertThat(run.ns.subList(ITEMS - moved.length, ITEMS)).containsOnly(ahead);
  }

  /** A deleted record whose key went to a new record elsewhere: the new one comes at the place of the key. */
  @ParameterizedTest
  @MethodSource("directions")
  void aKeyCreatedAgainIsServedInItsPlace(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> {
      // the slot goes to a record out of the range
      replace(shape, MIDDLE, -5);
      inAnotherThread(() -> insert(shape, 10_000, MIDDLE * 10));
    });
    assertRows(shape, run, sorted(items(), asc));
    assertThat(run.ids).contains(10_000).doesNotContain(MIDDLE);
  }

  @ParameterizedTest
  @MethodSource("directions")
  void aRecordThatLeftTheRangeOrWasDeletedIsNoRow(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    final Run run = read(shape, asc, level, "LIMIT 2000", () -> {
      move(shape, MIDDLE, -5);
      inAnotherThread(() -> database.command("sql", "DELETE FROM " + shape.type() + " WHERE id = ?", MIDDLE + 5));
    });

    final List<Integer> expected = items();
    expected.remove((Integer) (MIDDLE * 10));
    expected.remove((Integer) (MIDDLE * 10 + 50));
    assertRows(shape, run, sorted(expected, asc));
  }

  /**
   * REPEATABLE_READ: the transaction read the record before another one moved it, and the index after that. No position is right for it, and
   * no read of the index changes that: the read ends, in order, and the record the transaction read keeps its value (#14558).
   */
  @ParameterizedTest
  @MethodSource("directions")
  void aRecordOnAPageReadBeforeTheIndexKeepsItsValue(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    if (level != TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ)
      return;
    create(shape);
    final RID middle = ridOf(shape, MIDDLE);
    database.begin(level);
    try {
      assertThat(database.lookupByRID(middle, true).asDocument().getInteger("n")).isEqualTo(MIDDLE * 10);
      move(shape, MIDDLE, 3_333);

      final Run run = pull(shape.cypher(asc, "LIMIT 2000"), 0, null);
      final List<Integer> expected = items();
      expected.remove((Integer) (MIDDLE * 10));
      assertRows(shape, run, sorted(expected, asc));
      assertThat(database.lookupByRID(middle, true).asDocument().getInteger("n")).isEqualTo(MIDDLE * 10);
    } finally {
      database.rollback();
    }
  }

  /** A null key takes its place from the index or from a scan of the label: a record a commit gives a value, or takes it from. */
  @ParameterizedTest
  @MethodSource("nullKeyReads")
  void aRecordIsServedOnceAmongTheNullKeysOrTheValues(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    // the first 250 have no key
    database.transaction(() -> database.command("sql", "UPDATE Job SET n = null, w = null WHERE id <= 250"));
    for (final boolean toValue : new boolean[] { true, false }) {
      // ascending the values come first, descending the null keys: one record of each side read already, one not
      final int servedNull = 1;
      final int laterNull = 240;
      final int servedValue = asc ? 251 : ITEMS;
      final int laterValue = 420;
      final Run run = read(shape, asc, level, "LIMIT 2000", () -> {
        if (toValue) {
          move(shape, servedNull, asc ? 5_555 : 3_333);
          move(shape, laterNull, asc ? 5_556 : 3_334);
        } else {
          move(shape, servedValue, null);
          move(shape, laterValue, null);
          // reopens the index: what was served before that is still not served again
          move(shape, 500, asc ? 5_555 : 2_555);
        }
      });
      final List<Integer> values = run.ns.stream().filter(n -> n != null).toList();
      assertThat(values).isEqualTo(sorted(values, asc));
      final int nulls = run.ns.size() - values.size();
      assertThat(asc ? run.ns.subList(values.size(), run.ns.size()) : run.ns.subList(0, nulls)).containsOnlyNulls();
      assertThat(run.ids).as("moved to a value: %s", toValue).doesNotHaveDuplicates();
      // what no commit touched is all there
      final Set<Integer> untouched = new HashSet<>();
      for (int i = 1; i <= ITEMS; i++)
        if (i != servedNull && i != laterNull && i != servedValue && i != laterValue)
          untouched.add(i);
      assertThat(run.ids).containsAll(untouched);
      if (toValue && !asc)
        assertThat(run.ids).contains(servedNull);
      else if (!toValue && asc)
        assertThat(run.ids).contains(servedValue, laterValue);
      database.transaction(() -> {
        database.command("sql", "UPDATE Job SET n = null, w = null WHERE id <= 250");
        database.command("sql", "UPDATE Job SET n = id * 10, w = id * 10 WHERE id > 250");
      });
    }
  }

  private static Stream<Arguments> nullKeyReads() {
    return reads().filter(read -> read.get()[0] == Shape.WHOLE_LABEL || read.get()[0] == Shape.WHOLE_LABEL_OF_NULLS);
  }

  /** What the transaction wrote itself, before the read, is read at its place, a concurrent commit or not. */
  @ParameterizedTest
  @MethodSource("directions")
  void theWritesOfTheTransactionAreReadAtTheirPlace(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    create(shape);
    for (final boolean overlap : new boolean[] { false, true }) {
      database.begin(level);
      try {
        database.command("sql", "UPDATE " + shape.type() + " SET n = 4005 WHERE id = 200").close();
        database.command("sql", "UPDATE " + shape.type() + " SET n = 1005 WHERE id = 500").close();
        final int newN = asc ? END + 5 : 5;
        final Run run = pull(shape.cypher(asc, "LIMIT 2000"), 1, overlap ? () -> move(shape, MIDDLE, newN) : null);

        final List<Integer> expected = items();
        expected.set(199, 4_005);
        expected.set(499, 1_005);
        // the updates read every record of the type first
        if (overlap && level == TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)
          expected.set(MIDDLE - 1, newN);
        assertRows(shape, run, sorted(expected, asc));
      } finally {
        database.rollback();
      }
    }
  }

  /** The keys of every type an index gives the order of are compared with the record, and are a place to resume from. */
  @ParameterizedTest
  @MethodSource("keyTypes")
  void everyKeyTypeIsServedInOrder(final String type, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) throws Exception {
    final IntFunction<Object> value = switch (type) {
      case "LONG" -> i -> (long) i;
      case "SHORT" -> i -> (short) i;
      case "DOUBLE" -> i -> i + 0.25;
      case "DECIMAL" -> i -> new BigDecimal(i + ".10");
      case "STRING" -> i -> "k%06d".formatted(i);
      case "DATE" -> i -> LocalDate.of(2000, 1, 1).plusDays(i);
      default -> i -> LocalDateTime.of(2000, 1, 1, 0, 0, 0, type.equals("DATETIME_NANOS") ? 123_456_789 :
          type.equals("DATETIME_MICROS") ? 123_456_000 : type.equals("DATETIME") ? 123_000_000 : 0).plusMinutes(i);
    };
    database.command("sql", "CREATE VERTEX TYPE Typed BUCKETS 2");
    database.command("sql", "CREATE PROPERTY Typed.k " + type);
    database.command("sql", "CREATE INDEX ON Typed (k) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 1; i <= ITEMS; i++)
        database.newVertex("Typed").set("id", i).set("k", value.apply(i * 10)).set("pad", "x".repeat(700)).save();
    });

    final List<Integer> ids = new ArrayList<>();
    final int target = asc ? END + 5 : 5;
    database.begin(level);
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (r:Typed) WHERE r.k IS NOT NULL RETURN r.id AS id ORDER BY r.k " + (asc ? "ASC" : "DESC") + " LIMIT 1000")) {
      while (rs.hasNext()) {
        ids.add(rs.next().getProperty("id"));
        if (ids.size() == 1)
          inAnotherThread(() -> database.command("sql", "UPDATE Typed SET k = ? WHERE id = ?", value.apply(target), MIDDLE));
      }
    } finally {
      database.rollback();
    }
    final List<Integer> expected = new ArrayList<>();
    for (int i = 1; i <= ITEMS; i++)
      if (i != MIDDLE)
        expected.add(i);
    if (!asc)
      Collections.reverse(expected);
    expected.add(MIDDLE);
    assertThat(ids).isEqualTo(expected);
  }

  private static Stream<Arguments> keyTypes() {
    return Stream.of("LONG", "SHORT", "DOUBLE", "DECIMAL", "STRING", "DATE", "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS",
        "DATETIME_NANOS").flatMap(type -> Stream.of(true, false).flatMap(asc -> Stream.of(TRANSACTION_ISOLATION_LEVEL.values())
        .map(level -> Arguments.of(type, asc, level))));
  }

  /**
   * min() and max() are the first row of the index: a REPEATABLE_READ transaction holds the page of the index since before a commit moved
   * the record that page has at the end of the range, and reads the record now.
   */
  @ParameterizedTest
  @ValueSource(strings = { "", " WHERE r.n > 0" })
  void minAndMaxAreTheValueOfTheRecordAtTheEndOfTheIndex(final String where) throws Exception {
    create(Shape.RANGE);
    database.begin(TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // reads the index and the record of the middle
      assertThat(single("MATCH (r:Job) WHERE r.n >= 3000 RETURN r.n AS n ORDER BY r.n LIMIT 1").<Integer>getProperty("n")).isEqualTo(3_000);
      move(Shape.RANGE, 1, 4_005);
      move(Shape.RANGE, ITEMS, 4_006);
      assertThat(single("MATCH (r:Job)" + where + " RETURN min(r.n) AS n").<Integer>getProperty("n")).isEqualTo(20);
      assertThat(single("MATCH (r:Job)" + where + " RETURN max(r.n) AS n").<Integer>getProperty("n")).isEqualTo(5_990);
    } finally {
      database.rollback();
    }
  }

  /**
   * Random moves, deletes and reused slots between the rows of a read, on text keys and with equal keys: the rows are in the order of the
   * keys they answer, no record comes twice, and one no commit touched is never missing.
   */
  @ParameterizedTest
  @MethodSource("directions")
  void randomCommitsKeepTheOrderAndTheUntouchedRecords(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    if (shape != Shape.RANGE)
      return;
    database.command("sql", "CREATE VERTEX TYPE Task BUCKETS 4");
    database.command("sql", "CREATE PROPERTY Task.name STRING");
    database.command("sql", "CREATE INDEX ON Task (name) NOTUNIQUE");
    for (int seed = 0; seed < 5; seed++) {
      final Random random = new Random(seed);
      database.transaction(() -> {
        database.command("sql", "DELETE FROM Task");
        for (int i = 0; i < ITEMS; i++)
          database.newVertex("Task").set("id", i).set("name", name(random)).set("pad", "x".repeat(700)).save();
      });
      final Set<Integer> untouched = new HashSet<>();
      for (int i = 0; i < ITEMS; i++)
        untouched.add(i);
      final List<Integer> ids = new ArrayList<>();
      final List<String> names = new ArrayList<>();
      int nextId = ITEMS;
      database.begin(level);
      try (final ResultSet rs = database.query("opencypher", "MATCH (t:Task) WHERE t.name > '' RETURN t.id AS id, t.name AS name "
          + "ORDER BY t.name " + (asc ? "ASC" : "DESC") + " LIMIT 5000")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          ids.add(row.getProperty("id"));
          names.add(row.getProperty("name"));
          if (ids.size() % 40 != 1)
            continue;
          final int moved = random.nextInt(ITEMS);
          final int deleted = random.nextInt(ITEMS);
          final int added = nextId++;
          untouched.remove(moved);
          untouched.remove(deleted);
          final String movedTo = name(random);
          final String addedName = name(random);
          inAnotherThread(() -> {
            database.command("sql", "UPDATE Task SET name = ? WHERE id = ?", movedTo, moved);
            database.command("sql", "DELETE FROM Task WHERE id = ?", deleted);
          });
          inAnotherThread(() -> database.newVertex("Task").set("id", added).set("name", addedName).set("pad", "x".repeat(700)).save());
        }
      } finally {
        database.rollback();
      }
      assertThat(names).as("seed %d", seed).isSortedAccordingTo(asc ? Comparator.naturalOrder() : Comparator.reverseOrder());
      assertThat(ids).as("seed %d", seed).doesNotHaveDuplicates().containsAll(untouched);
    }
  }

  private static String name(final Random random) {
    return "task" + (100 + random.nextInt(300));
  }

  /**
   * The vertices with no key come first, from a scan of the label: a REPEATABLE_READ transaction then holds every record as it was. An index
   * read before that scan is of the same state.
   */
  private static boolean readsEveryPageFirst(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level) {
    return shape == Shape.WHOLE_LABEL && !asc && level == TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ;
  }

  private record Run(List<Integer> ids, List<Integer> ns) {
  }

  private interface Commit {
    void run() throws Exception;
  }

  private static void assertRows(final Shape shape, final Run run, final List<Integer> expected) {
    final List<Integer> rows = new ArrayList<>(expected.size() * shape.rows());
    for (final Integer n : expected)
      for (int i = 0; i < shape.rows(); i++)
        rows.add(n);
    assertThat(run.ns).isEqualTo(rows);
    assertThat(new HashSet<>(run.ids)).hasSize(expected.size());
  }

  /** Runs the statement in a transaction of its own, the commit after its first row. */
  private Run read(final Shape shape, final boolean asc, final TRANSACTION_ISOLATION_LEVEL level, final String window, final Commit commit)
      throws Exception {
    final String cypher = shape.cypher(asc, window);
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher)) {
      assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 1)).contains(shape.plan);
    }
    database.begin(level);
    try {
      return pull(cypher, 1, commit);
    } finally {
      database.rollback();
    }
  }

  private Run pull(final String cypher, final int rowsBefore, final Commit commit) throws Exception {
    final Run run = new Run(new ArrayList<>(), new ArrayList<>());
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        run.ids.add(row.getProperty("id"));
        run.ns.add(row.getProperty("n"));
        if (run.ids.size() == rowsBefore && commit != null)
          commit.run();
      }
    }
    return run;
  }

  private Result single(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return rs.next();
    }
  }

  private void create(final Shape shape) {
    if (shape.isEdge()) {
      database.command("sql", "CREATE VERTEX TYPE A BUCKETS 1");
      database.command("sql", "CREATE VERTEX TYPE B BUCKETS 1");
      database.command("sql", "CREATE EDGE TYPE REL BUCKETS 1");
      database.command("sql", "CREATE PROPERTY REL.n INTEGER");
      database.command("sql", "CREATE INDEX ON REL (n) NOTUNIQUE");
    } else {
      database.command("sql", "CREATE VERTEX TYPE Base BUCKETS 1");
      database.command("sql", "CREATE PROPERTY Base.t INTEGER");
      database.command("sql", "CREATE INDEX ON Base (t) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE Sibling EXTENDS Base BUCKETS 1");
      database.command("sql", "CREATE VERTEX TYPE Job EXTENDS Base BUCKETS 1");
      for (final String property : new String[] { "n", "w", "c", "d" })
        database.command("sql", "CREATE PROPERTY Job." + property + " INTEGER");
      database.command("sql", "CREATE INDEX ON Job (n) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Job (w) NOTUNIQUE NULL_STRATEGY INDEX");
      database.command("sql", "CREATE INDEX ON Job (c, d) NOTUNIQUE");
    }
    database.transaction(() -> {
      if (shape.isEdge())
        // out of the range, for the seek of the range to be cheaper than an expansion of every A
        for (int i = 1; i <= 20_000; i++)
          newEdge(-i).set("id", -i).save();
      // the records around MIDDLE are the last ones, far from the pages the first rows are on
      for (int i = 1; i <= ITEMS; i++)
        if (Math.abs(i - MIDDLE) > 60)
          insert(shape, i, i * 10);
      for (int i = MIDDLE - 60; i <= MIDDLE + 60; i++)
        if (i != MIDDLE)
          insert(shape, i, i * 10);
    });
    database.transaction(() -> {
      insert(shape, MIDDLE, MIDDLE * 10);
      if (!shape.isEdge())
        for (int i = 1; i <= 50; i++)
          database.newVertex("Sibling").set("id", -i).set("t", i * 100 + 1).save();
    });
  }

  private MutableEdge newEdge(final int n) {
    final MutableVertex a = database.newVertex("A").save();
    final MutableVertex b = database.newVertex("B").save();
    return a.newEdge("REL", b, "n", n);
  }

  private RID[] endsOfMiddle;

  private RID insert(final Shape shape, final int id, final int n) {
    if (shape.isEdge()) {
      // A new edge goes between the vertices of a deleted one: under REPEATABLE_READ a vertex created on a page the transaction holds
      // is not there for it, and following the edge to it is refused with a retryable conflict
      final Vertex a = id > ITEMS ? endsOfMiddle[0].asVertex() : database.newVertex("A").save();
      final Vertex b = id > ITEMS ? endsOfMiddle[1].asVertex() : database.newVertex("B").save();
      if (id == MIDDLE)
        endsOfMiddle = new RID[] { a.getIdentity(), b.getIdentity() };
      return a.newEdge("REL", b, "n", n, "id", id, "pad", "x".repeat(700)).getIdentity();
    }
    return database.newVertex("Job").set("id", id).set("n", n).set("w", n).set("t", n).set("c", n / 1_000).set("d", n)
        .set("pad", "x".repeat(700)).save().getIdentity();
  }

  private static List<Integer> items() {
    final List<Integer> ns = new ArrayList<>();
    for (int i = 1; i <= ITEMS; i++)
      ns.add(i * 10);
    return ns;
  }

  private static List<Integer> sorted(final List<Integer> ns, final boolean asc) {
    final List<Integer> sorted = new ArrayList<>(ns);
    sorted.sort(asc ? Comparator.naturalOrder() : Collections.reverseOrder());
    return sorted;
  }

  private RID ridOf(final Shape shape, final int id) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + shape.type() + " WHERE id = ?", id)) {
      return rs.next().getIdentity().orElseThrow();
    }
  }

  private void move(final Shape shape, final int id, final Integer newN) throws Exception {
    inAnotherThread(() -> {
      if (shape.isEdge())
        database.command("sql", "UPDATE REL SET n = ? WHERE id = ?", newN, id);
      else
        database.command("sql", "UPDATE Job SET n = ?, w = ?, t = ?, c = ?, d = ? WHERE id = ?", newN, newN, newN,
            newN == null ? null : newN / 1_000, newN, id);
    });
  }

  /** Deletes a record and adds another one, which takes its slot. */
  private void replace(final Shape shape, final int id, final int newN) throws Exception {
    final RID[] rids = new RID[2];
    inAnotherThread(() -> {
      rids[0] = ridOf(shape, id);
      database.deleteRecord(database.lookupByRID(rids[0], true));
    });
    inAnotherThread(() -> rids[1] = insert(shape, ITEMS + 1, newN));
    assertThat(rids[1]).as("the new record takes the slot of the deleted one").isEqualTo(rids[0]);
  }

  private void inAnotherThread(final Runnable work) throws Exception {
    final FutureTask<Void> task = new FutureTask<>(() -> {
      database.transaction(work::run);
      return null;
    });
    new Thread(task).start();
    task.get(60, TimeUnit.SECONDS);
  }
}
