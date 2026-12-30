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
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A range on an indexed property is read from the index when its bound is a function of parameters, {@code datetime({epochMillis: $x})}
 * or {@code $x + duration({days: 1})}, as it is for {@code $x} itself. Every answer is compared with the one of the same nodes under a
 * type without an index.
 */
class CypherComputedRangeBoundTest extends TestHelper {
  private static final LocalDateTime BASE = LocalDateTime.of(2024, 1, 10, 0, 0);
  private static final int           ROWS = 20;

  private boolean checkIntegrity = true;

  /** What the 20 nodes of each property type hold, as Cypher; {@code i} is the number of the node. */
  private static final Map<String, String> STORED = new LinkedHashMap<>();

  static {
    STORED.put("DATE", "date('2024-01-01') + duration({days: i})");
    for (final String type : new String[] { "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS" })
      STORED.put(type, "localdatetime('2024-01-01T00:00:00') + duration({days: i})");
    STORED.put("ZONED_DATETIME", "datetime('2024-01-01T00:00:00+02:00') + duration({days: i})");
    STORED.put("LOCAL_TIME", "localtime({hour: i})");
    STORED.put("DURATION", "duration({days: i})");
    STORED.put("STRING", "toString(i)");
    STORED.put("INTEGER", "i");
    STORED.put("DOUBLE", "i + 0.5");
    // the index rounds a double to the nearest float, and $number / 3.0 is a key of it only then
    STORED.put("FLOAT", "i / 3.0");
  }

  /** Bounds a statement computes from its parameters. */
  private static final List<String> BOUNDS = List.of(
      "datetime({epochMillis: $ms})", "datetime({epochMillis: $ms + 1})", "datetime($text)", "datetime($zoned)", "datetime($finer)",
      "datetime($native)", "coalesce($null, $native)", "coalesce($null, $nativeDay)",
      "datetime.truncate('month', datetime($text))", "datetime.fromEpochMillis($ms)", "localdatetime($text)",
      "localdatetime.truncate('day', localdatetime($text))", "date($day)", "date.truncate('month', date($day))",
      "date($day) + duration({days: 1})", "$native + duration({days: 1})", "$nativeDay + duration({days: 1})",
      "datetime($text) - duration($iso)", "localtime($time)", "duration($iso)", "datetime('Europe/Rome')",
      // no value, or none of the kind of the key
      "datetime($null)", "date($null)", "datetime({epochMillis: $null})", "$null + 1", "datetime($bad)", "date($number)",
      // the same rule for the other kinds
      "$number + 1", "$number / 2.0", "$number / 3.0", "$number / 0", "0.0 / 0.0", "toString($number)", "toInteger($digits)", "substring($digits, 1)",
      "[$number]", "$number > 3");

  private static final Map<String, Object> PARAMETERS = new HashMap<>();

  static {
    PARAMETERS.put("ms", BASE.toInstant(ZoneOffset.UTC).toEpochMilli());
    PARAMETERS.put("text", "2024-01-10T00:00:00");
    PARAMETERS.put("zoned", "2024-01-10T02:00:00+02:00");
    PARAMETERS.put("finer", "2024-01-10T00:00:00.0000005Z");
    PARAMETERS.put("native", BASE);
    PARAMETERS.put("nativeDay", BASE.toLocalDate());
    PARAMETERS.put("day", "2024-01-10");
    PARAMETERS.put("iso", "P3D");
    PARAMETERS.put("time", "09:00:00");
    PARAMETERS.put("null", null);
    PARAMETERS.put("bad", "not a date-time");
    PARAMETERS.put("number", 7);
    PARAMETERS.put("digits", "12");
    PARAMETERS.put("last", "2024-01-15T00:00:00");
  }

  private static final List<String> SHAPES = List.of(
      "MATCH (n:%s) WHERE n.p > %s RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p >= %s RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p < %s RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p <= %s RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p = %s RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE %s < n.p RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE %s >= n.p RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p >= %s AND n.p < datetime($last) RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p >= $native AND n.p <= %s RETURN n.id AS id ORDER BY id",
      "MATCH (n:%s) WHERE n.p >= %s RETURN n.id AS id ORDER BY n.p LIMIT 3",
      "MATCH (n:%s) WHERE n.p <= %s RETURN n.id AS id ORDER BY n.p DESC LIMIT 3",
      "MATCH (n:%s) WHERE n.p <= %s RETURN count(*) AS id",
      "MATCH (n:%s) WHERE n.p <= %s RETURN max(n.p) = n.p AS id, n.id AS k ORDER BY k",
      "MATCH (n:%s) WHERE n.p > %s OR n.id = 1 RETURN n.id AS id ORDER BY id",
      "UNWIND [1] AS i MATCH (n:%s) WHERE n.p > %s RETURN n.id AS id ORDER BY id");

  @Tag("slow")
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "NOTUNIQUE", "UNIQUE", "UNIQUE_HASH", "NOTUNIQUE NULL_STRATEGY INDEX" })
  void aComputedBoundAnswersWithTheIndexAsWithoutIt(final String indexKind) {
    createTypes(indexKind);
    final List<String> differences = new ArrayList<>();
    int withRows = 0;
    for (final String property : STORED.keySet())
      for (final String bound : BOUNDS)
        for (final String shape : SHAPES) {
          final String indexed = run(String.format(shape, "I_" + property, bound));
          final String scanned = run(String.format(shape, "N_" + property, bound));
          // The error of a bound is raised for a node it is compared with, and the other bound of the range can leave none
          final boolean emptyRange = shape.contains("$native") && indexed.equals("rows []") && !scanned.startsWith("rows");
          if (!indexed.equals(scanned) && !emptyRange)
            differences.add(property + " | " + String.format(shape, "T", bound) + " | " + indexed + " | " + scanned);
          else if (scanned.startsWith("rows [") && !scanned.equals("rows []"))
            ++withRows;
        }
    assertThat(differences).as("property | statement | with the index | without it").isEmpty();
    assertThat(withRows).as("statements that answered rows").isGreaterThan(1000);
  }

  @ParameterizedTest
  @ValueSource(strings = { "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS" })
  void aDateTimeRangeReadsTheIndex(final String property) {
    createTypes("NOTUNIQUE");
    for (final String bound : new String[] { "datetime({epochMillis: $ms})", "datetime($text)", "localdatetime($text)",
        "$native + duration({days: 1})", "datetime.truncate('day', datetime($text))", "datetime.fromEpochMillis($ms)" }) {
      assertThat(explain("MATCH (n:I_" + property + ") WHERE n.p >= " + bound + " RETURN n.id AS id")).as(bound)
          .contains("NodeIndexRangeScan(n:I_" + property + ")").contains("p >= ");
      assertThat(explain("MATCH (n:I_" + property + ") WHERE " + bound + " > n.p RETURN n.id AS id")).as(bound)
          .contains("NodeIndexRangeScan(n:I_" + property + ")").contains("p < ");
    }
    assertThat(run("MATCH (n:I_" + property + ") WHERE n.p >= datetime($text) AND n.p < datetime($last) RETURN n.id AS id ORDER BY id"))
        .isEqualTo("rows [9, 10, 11, 12, 13]");
  }

  @Test
  void theRangeStartsAndEndsAtTheComputedBounds() {
    createTypes("NOTUNIQUE");
    final String statement = "MATCH (n:I_DATETIME) WHERE n.p >= datetime($text) AND n.p < datetime($last) RETURN n.id AS id ORDER BY n.p LIMIT 9";
    assertThat(explain(statement)).contains("[index order]");
    final long before = readRecords();
    assertThat(run(statement)).isEqualTo("rows [9, 10, 11, 12, 13]");
    assertThat(readRecords() - before).as("records read").isLessThan(ROWS / 2);
  }

  @Test
  void aDayRangeAndANumberRangeReadTheIndex() {
    createTypes("NOTUNIQUE");
    for (final String bound : new String[] { "date($day)", "date($day) + duration({days: 1})", "$nativeDay + duration({days: 1})",
        "date.truncate('month', date($day))" })
      assertThat(explain("MATCH (n:I_DATE) WHERE n.p > " + bound + " RETURN n.id AS id")).as(bound).contains("NodeIndexRangeScan");
    assertThat(explain("MATCH (n:I_INTEGER) WHERE n.p > $number + 1 RETURN n.id AS id")).contains("NodeIndexRangeScan");
    assertThat(explain("MATCH (n:I_STRING) WHERE n.p > toString($number) RETURN n.id AS id")).contains("NodeIndexRangeScan");
  }

  /** Not a bound: the clock, a random number, a function registered at run time, a value of the row, and an equality. */
  @Test
  void aValueThatCanDifferBetweenTwoReadsIsLeftToTheFilter() {
    createTypes("NOTUNIQUE");
    CypherFunctionRegistry.register(new CountingFunction("test.counting", 1, 1));
    try {
      for (final String condition : new String[] { "n.p > datetime()", "n.p > localdatetime()", "n.p > datetime() - duration($iso)",
          "n.p > datetime.realtime()", "n.p > datetime({epochMillis: timestamp()})", "n.p > datetime({epochMillis: toInteger(rand() * 1000)})",
          "n.p > datetime({epochMillis: test.counting($ms)})", "n.p > datetime({epochMillis: n.id})", "n.p = datetime($text)" })
        assertThat(explain("MATCH (n:I_DATETIME) WHERE " + condition + " RETURN n.id AS id")).as(condition)
            .contains("NodeByLabelScan").doesNotContain("NodeIndexRangeScan");
    } finally {
      CypherFunctionRegistry.unregister("test.counting");
    }
    assertThat(run("MATCH (n:I_DATETIME) WHERE n.p = datetime($text) RETURN n.id AS id")).isEqualTo("rows [9]");
  }

  /** The keys of these types are not in an order a computed value can bound: the label is read, as before. */
  @Test
  void aPropertyWhoseKeysNoComputedValueBoundsIsScanned() {
    createTypes("NOTUNIQUE");
    assertThat(explain("MATCH (n:I_ZONED_DATETIME) WHERE n.p > datetime($text) RETURN n.id AS id")).doesNotContain("NodeIndexRangeScan");
    assertThat(explain("MATCH (n:I_LOCAL_TIME) WHERE n.p > localtime($time) RETURN n.id AS id")).doesNotContain("NodeIndexRangeScan");
    assertThat(explain("MATCH (n:I_DURATION) WHERE n.p > duration($iso) RETURN n.id AS id")).doesNotContain("NodeIndexRangeScan");
    // the other bound of the property still reads the index
    assertThat(explain("MATCH (n:I_ZONED_DATETIME) WHERE n.p > $native AND n.p < datetime($last) RETURN n.id AS id"))
        .contains("NodeIndexRangeScan");
  }

  /** With these settings a key is cut to the millisecond, so a finer bound must not start or end the range one key off. */
  @ParameterizedTest
  @ValueSource(strings = { "java.util.Date", "java.util.Calendar", "java.time.ZonedDateTime", "java.time.Instant" })
  void aBoundFinerThanAMillisecondAnswersUnderEveryDateTimeImplementation(final String implementation) throws Exception {
    final Object before = GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getValue();
    GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(Class.forName(implementation));
    try {
      createTypes("NOTUNIQUE");
      final List<String> differences = new ArrayList<>();
      for (final String property : new String[] { "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS" }) {
        for (final String type : new String[] { "I_" + property, "N_" + property })
          database.transaction(() -> database.command("opencypher",
              "CREATE (:" + type + " {id: 100, p: localdatetime('2024-01-10T00:00:00.000456')})").close());
        for (final String bound : new String[] { "datetime($text)", "datetime($finer)", "datetime('2024-01-10T00:00:00.0004Z')",
            "datetime('2024-01-10T00:00:00.000456Z')", "datetime('2024-01-09T23:59:59.9999Z')" })
          for (final String operator : new String[] { "<", "<=", ">", ">=" }) {
            final String statement = "MATCH (n:%s) WHERE n.p " + operator + " " + bound + " RETURN n.id AS id ORDER BY id";
            final String indexed = run(String.format(statement, "I_" + property));
            final String scanned = run(String.format(statement, "N_" + property));
            if (!indexed.equals(scanned))
              differences.add(property + " | " + statement + " | " + indexed + " | " + scanned);
          }
      }
      assertThat(differences).isEmpty();
    } finally {
      GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(before);
      // with Date and Calendar the keys of DATETIME_MICROS and DATETIME_NANOS are cut, which the check reports (issue #16039)
      checkIntegrity = false;
    }
  }

  /**
   * A bound the key type rounds, as a parameter, a computed value and a literal: the comparison reads a DOUBLE as the FLOAT it rounds to,
   * a finite DOUBLE past the greatest FLOAT is below an infinite key, and an infinite one equals the decimals past the greatest double.
   */
  @Test
  void aBoundTheKeyTypeRoundsAnswersAsWithoutTheIndex() {
    final Map<String, List<Object>> stored = new LinkedHashMap<>();
    stored.put("FLOAT", List.of(0.1f, Math.nextUp(0.1f), Math.nextDown(0.1f), 16777216f, Float.MAX_VALUE, -Float.MAX_VALUE,
        Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY));
    stored.put("DOUBLE", List.of(0.1d, 9007199254740992d, Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY));
    stored.put("DECIMAL", List.of(new BigDecimal("0.1"), new BigDecimal("0.0999999999"), new BigDecimal("1e400"), new BigDecimal("-1e400")));
    stored.put("INTEGER", List.of(0, 1, 16777216, Integer.MAX_VALUE, Integer.MIN_VALUE));
    stored.put("LONG", List.of(0L, 1L, 9007199254740992L, 9007199254740993L, Long.MAX_VALUE, Long.MIN_VALUE));
    final List<Object> bounds = List.of(0.0999999999d, 0.1000000001d, 0.1d, 0.1f, 0.5d, 16777217L, 1e39d, -1e39d, 9007199254740993L, 1e300d,
        Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, new BigDecimal("1e39"), new BigDecimal("-1e39"), new BigDecimal("0.0999999999"));
    final List<String> differences = new ArrayList<>();
    for (final Map.Entry<String, List<Object>> entry : stored.entrySet()) {
      for (final String type : new String[] { "RI_" + entry.getKey(), "RN_" + entry.getKey() }) {
        database.command("sql", "CREATE VERTEX TYPE " + type).close();
        database.command("sql", "CREATE PROPERTY " + type + ".p " + entry.getKey()).close();
        if (type.startsWith("RI_"))
          database.command("sql", "CREATE INDEX ON " + type + " (p) NOTUNIQUE").close();
        database.transaction(() -> {
          for (int i = 0; i < entry.getValue().size(); i++)
            database.newVertex(type).set("id", i).set("p", entry.getValue().get(i)).save();
        });
      }
      for (final Object bound : bounds) {
        PARAMETERS.put("bound", bound);
        final List<String> forms = new ArrayList<>(List.of("$bound", "$bound * 1.0", "coalesce($null, $bound)"));
        if (bound instanceof Long || bound instanceof Double d && Double.isFinite(d))
          forms.add(bound.toString());
        for (final String form : forms)
          for (final String operator : new String[] { "<", "<=", ">", ">=" })
            for (final String before : new String[] { "", "UNWIND [1] AS i " }) {
              final String statement = before + "MATCH (n:%s) WHERE n.p " + operator + " " + form + " RETURN n.id AS id ORDER BY id";
              final String indexed = run(String.format(statement, "RI_" + entry.getKey()));
              final String scanned = run(String.format(statement, "RN_" + entry.getKey()));
              if (!indexed.equals(scanned))
                differences.add(entry.getKey() + " | " + statement + " | " + bound + " | " + indexed + " | " + scanned);
            }
      }
    }
    assertThat(differences).as("property | statement | bound | with the index | without it").isEmpty();
    PARAMETERS.put("bound", 1e39d);
    assertThat(run("MATCH (n:RI_FLOAT) WHERE n.p > $bound RETURN n.id AS id")).isEqualTo("rows [6]");
    assertThat(explain("MATCH (n:RI_FLOAT) WHERE n.p > $bound * 1.0 RETURN n.id AS id")).contains("NodeIndexRangeScan");
  }

  /** The plan is cached before the application registers its own function under the name of a built-in one the bound calls. */
  @Test
  void aFunctionRegisteredOverABuiltInAfterThePlanIsLeftToTheFilter() {
    createTypes("NOTUNIQUE");
    // the first call answers past every key, a later one below them: only the first node the filter reads is rejected
    assertAnswersAsWithoutTheIndex(1_000_000, -1_000_000);
  }

  /** A null from the first call does not say that the bound is null for every node. */
  @Test
  void aFunctionRegisteredOverABuiltInThatAnswersNullOnceIsLeftToTheFilter() {
    createTypes("NOTUNIQUE");
    assertAnswersAsWithoutTheIndex(null, 0);
  }

  /** A cached plan keeps calling the function it resolved, after the application took it away again. */
  @Test
  void aFunctionUnregisteredAfterThePlanResolvedItIsLeftToTheFilter() {
    createTypes("NOTUNIQUE");
    for (final String type : new String[] { "N_INTEGER", "I_INTEGER" }) {
      final String statement = "MATCH (n:" + type + ") WHERE n.p > coalesce(null, toIntegerOrNull($digits)) RETURN n.id AS id ORDER BY id LIMIT 2";
      // past every key at first, below them from the fourth call: the first statement makes the first three
      final CountingFunction function = new CountingFunction("tointegerornull", null, 0);
      CypherFunctionRegistry.register(function);
      try {
        run(statement);
      } finally {
        CypherFunctionRegistry.unregister(function.getName());
        FunctionRegistry.unregister(function.getName());
      }
      assertThat(function.calls).as(type).isPositive();
      function.calls = 0;
      assertThat(run(statement)).as(type).isEqualTo("rows [2, 3]");
      assertThat(function.calls).as("the plan calls the function it resolved").isGreaterThan(1);
    }
  }

  @Test
  void aBoundThatSleepsIsLeftToTheFilter() {
    createTypes("NOTUNIQUE");
    assertThat(explain("MATCH (n:I_INTEGER) WHERE n.p > coalesce(util.sleep(1), 5) RETURN n.id AS id")).doesNotContain("NodeIndexRangeScan");
  }

  /** The replaced function is called by the filter alone, so both types answer the same, call by call. */
  private void assertAnswersAsWithoutTheIndex(final Integer first, final long step) {
    for (final String type : new String[] { "N_INTEGER", "I_INTEGER" }) {
      final String statement = "MATCH (n:" + type + ") WHERE n.p > coalesce($first, toIntegerOrNull($digits)) RETURN n.id AS id ORDER BY id LIMIT 2";
      PARAMETERS.put("first", 18);
      assertThat(run(statement)).as(type).isEqualTo("rows [19, 20]");
      PARAMETERS.put("first", null);
      final CountingFunction function = new CountingFunction("tointegerornull", first, step);
      CypherFunctionRegistry.register(function);
      try {
        assertThat(run(statement)).as(type).isEqualTo("rows [2, 3]");
        assertThat(function.calls).as("calls of the registered function").isGreaterThan(1);
      } finally {
        CypherFunctionRegistry.unregister(function.getName());
        FunctionRegistry.unregister(function.getName());
      }
    }
  }

  /** A computed bound does not take the place of a bound the caller passed on the same side, wherever it is written. */
  @Test
  void aBoundOfTheCallerIsKeptOverAComputedOne() {
    createTypes("NOTUNIQUE");
    PARAMETERS.put("cursor", BASE.plusDays(8));
    for (final String condition : new String[] { "n.p >= $cursor AND n.p >= datetime('2024-01-02T00:00:00')",
        "n.p >= datetime('2024-01-02T00:00:00') AND n.p >= $cursor" }) {
      final long before = readRecords();
      assertThat(run("MATCH (n:I_DATETIME) WHERE " + condition + " RETURN n.id AS id ORDER BY n.p LIMIT 2")).isEqualTo("rows [17, 18]");
      assertThat(readRecords() - before).as(condition).isLessThan(ROWS / 2);
    }
  }

  /** The computed bound is left to the filter, and the index that holds the nodes with a value is still read. */
  @Test
  void anUnusableBoundDoesNotHideTheIndexOfIsNotNull() {
    createTypes("NOTUNIQUE");
    assertThat(explain("MATCH (n:I_ZONED_DATETIME) WHERE n.p IS NOT NULL AND n.p > datetime($text) RETURN n.id AS id"))
        .contains("NodeIndexRangeScan");
  }

  /** The plan is cached under the text of the statement: every execution computes its own bound. */
  @Test
  void aCachedPlanComputesTheBoundOfEachExecution() {
    createTypes("NOTUNIQUE");
    for (int day = 1; day <= ROWS; day++) {
      final Map<String, Object> parameters = new HashMap<>();
      parameters.put("from", LocalDate.of(2024, 1, 1).plusDays(day).toString());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:I_DATETIME) WHERE n.p >= datetime($from) RETURN count(*) AS c",
          parameters)) {
        assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(ROWS - day + 1);
      }
    }
  }

  /** A statement that moves the nodes it reads along the index meets each of them once. */
  @Test
  void aWriteOfTheBoundedKeyMeetsEachNodeOnce() {
    createTypes("NOTUNIQUE");
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (n:I_DATETIME) WHERE n.p >= datetime($text) SET n.p = n.p + duration({days: 100}) RETURN count(*) AS c", PARAMETERS)) {
        assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(12);
      }
    });
    assertThat(run("MATCH (n:I_DATETIME) WHERE n.p >= datetime($text) RETURN count(*) AS id")).isEqualTo("rows [12]");
  }

  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return checkIntegrity;
  }

  private void createTypes(final String indexKind) {
    for (final Map.Entry<String, String> stored : STORED.entrySet()) {
      final String property = stored.getKey();
      for (final String type : new String[] { "I_" + property, "N_" + property }) {
        database.command("sql", "CREATE VERTEX TYPE " + type).close();
        database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER").close();
        database.command("sql", "CREATE PROPERTY " + type + ".p " + property).close();
        if (type.startsWith("I_"))
          database.command("sql", "CREATE INDEX ON " + type + " (p) " + indexKind).close();
        database.transaction(() -> {
          database.command("opencypher", "UNWIND range(1, " + ROWS + ") AS i CREATE (:" + type + " {id: i, p: " + stored.getValue() + "})")
              .close();
          database.command("opencypher", "CREATE (:" + type + " {id: 0})").close();
        });
      }
    }
  }

  private String explain(final String statement) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement, PARAMETERS)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private long readRecords() {
    return ((Number) database.getStats().get("readRecord")).longValue();
  }

  /** The ids the statement answers, or the class of the exception at the bottom of what it threw. */
  private String run(final String statement) {
    try (final ResultSet rs = database.query("opencypher", statement, PARAMETERS)) {
      final List<Object> ids = new ArrayList<>();
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
      return "rows " + ids;
    } catch (final RuntimeException e) {
      Throwable root = e;
      while (root.getCause() != null)
        root = root.getCause();
      return root.getClass().getSimpleName();
    }
  }

  private static class CountingFunction implements StatelessFunction {
    private final String name;
    /** Null for a first call that answers null, the later ones then counting from zero. */
    private final Integer first;
    private final long   step;
    private long         calls;

    private CountingFunction(final String name, final Integer first, final long step) {
      this.name = name;
      this.first = first;
      this.step = step;
    }

    @Override
    public String getName() {
      return name;
    }

    @Override
    public int getMinArgs() {
      return 1;
    }

    @Override
    public int getMaxArgs() {
      return 1;
    }

    @Override
    public String getDescription() {
      return "A function that answers differently on each call";
    }

    @Override
    public Object execute(final Object[] args, final CommandContext context) {
      final long call = calls++;
      if (first == null)
        return call == 0 ? null : step * call;
      return first + step * call;
    }
  }
}
