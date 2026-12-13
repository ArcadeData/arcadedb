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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.query.sql.parser.LocalResultSet;
import com.arcadedb.query.sql.parser.MatchStatement;
import com.arcadedb.query.sql.parser.SelectStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.schema.LocalSchema;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Generated statements answered twice, once with the key indexes of the type and once by a scan
 * ({@link SelectExecutionPlanner#withoutKeyIndexes()}, {@link MatchExecutionPlanner#withoutKeyIndexes()}): the scan filtered by the
 * condition is the reference, and an index plan must return the same rows, in the same order when the statement orders them
 * totally. The conditions mix equalities, ranges, BETWEEN, IN, IS NULL, negations, AND, OR, nulls, absent properties and values of
 * another type than the property's, over single-property, composite and unique indexes; some statements add ORDER BY, LIMIT and
 * SKIP, or count the rows instead.
 */
class IndexVersusScanDifferentialTest extends TestHelper {
  private static final int    RECORDS    = 1_500;
  private static final int    STATEMENTS = 1_500;
  private static final long[] SEEDS      = { 1, 2, 3 };

  private static final String[] PROPERTIES = { "a", "b", "c", "d", "e" };

  @Test
  void selectStatementsAnswerTheSameRowsWithAndWithoutTheirIndexes() {
    createData();
    final List<String> differences = new ArrayList<>();
    int indexed = 0;
    for (final long seed : SEEDS) {
      final Random random = new Random(seed);
      for (int i = 0; i < STATEMENTS; i++) {
        final String sql = randomSelect(random);
        if (compareSelect(sql, differences))
          ++indexed;
      }
    }
    assertThat(indexed).as("statements an index plan answered").isGreaterThan(STATEMENTS / 3);
    assertThat(differences).as("statements whose index plan and scan disagree").isEmpty();
  }

  @Test
  void matchStatementsAnswerTheSameRowsWithAndWithoutTheirIndexes() {
    createData();
    final List<String> differences = new ArrayList<>();
    int indexed = 0;
    for (final long seed : SEEDS) {
      final Random random = new Random(100 + seed);
      for (int i = 0; i < STATEMENTS / 3; i++) {
        final String match = "MATCH {type: T, as: t, where: (" + condition(random, 0) + ")} RETURN t.id AS id";
        if (compareMatch(match, differences))
          ++indexed;
      }
    }
    assertThat(indexed).as("statements an index plan answered").isGreaterThan(STATEMENTS / 15);
    assertThat(differences).as("statements whose index plan and scan disagree").isEmpty();
  }

  private void createData() {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 4");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE PROPERTY T.a INTEGER");
    database.command("sql", "CREATE PROPERTY T.b STRING");
    database.command("sql", "CREATE PROPERTY T.c LONG");
    database.command("sql", "CREATE PROPERTY T.d DOUBLE");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
    database.command("sql", "CREATE INDEX ON T (a) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON T (b) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON T (c) UNIQUE");
    database.command("sql", "CREATE INDEX ON T (a, b) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON T (d) NOTUNIQUE");

    final Random random = new Random(7);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++) {
        final MutableDocument document = database.newDocument("T").set("id", i);
        // Every value set has a gap of nulls and of absent properties; c is unique when present
        if (random.nextInt(10) > 0)
          document.set("a", random.nextInt(20) - 5);
        else if (random.nextBoolean())
          document.set("a", null);
        if (random.nextInt(10) > 0)
          document.set("b", String.valueOf((char) ('a' + random.nextInt(8))) + random.nextInt(4));
        if (random.nextInt(8) > 0)
          document.set("c", (long) i * 3 - 1_000);
        if (random.nextInt(6) > 0)
          document.set("d", random.nextInt(40) / 4.0 - 2);
        // an unindexed property, to mix scanned and indexed conditions
        document.set("e", random.nextInt(5));
        document.save();
      }
    });
  }

  private static String randomSelect(final Random random) {
    final String where = condition(random, 0);
    if (random.nextInt(6) == 0)
      return "SELECT count(*) AS n FROM T WHERE " + where;
    final StringBuilder sql = new StringBuilder("SELECT id FROM T WHERE ").append(where);
    if (random.nextInt(3) == 0) {
      // id last makes the order total, so LIMIT and SKIP select the same rows on both plans
      final String first = PROPERTIES[random.nextInt(4)];
      sql.append(" ORDER BY ").append(first).append(random.nextBoolean() ? " ASC" : " DESC").append(", id")
          .append(random.nextBoolean() ? " ASC" : " DESC");
      if (random.nextBoolean())
        sql.append(" SKIP ").append(random.nextInt(20));
      if (random.nextBoolean())
        sql.append(" LIMIT ").append(1 + random.nextInt(40));
    }
    return sql.toString();
  }

  private static String condition(final Random random, final int depth) {
    final int kind = random.nextInt(depth >= 2 ? 6 : 9);
    if (kind == 6)
      return "(" + condition(random, depth + 1) + " AND " + condition(random, depth + 1) + ")";
    if (kind == 7)
      return "(" + condition(random, depth + 1) + " OR " + condition(random, depth + 1) + ")";
    if (kind == 8)
      return "NOT (" + condition(random, depth + 1) + ")";

    final String property = PROPERTIES[random.nextInt(PROPERTIES.length)];
    return switch (random.nextInt(9)) {
      case 0 -> property + " = " + literal(random, property);
      case 1 -> property + " <> " + literal(random, property);
      case 2 -> property + " < " + literal(random, property);
      case 3 -> property + " >= " + literal(random, property);
      case 4 -> property + " > " + literal(random, property) + " AND " + property + " <= " + literal(random, property);
      case 5 -> property + " BETWEEN " + literal(random, property) + " AND " + literal(random, property);
      case 6 -> property + " IN [" + literal(random, property) + ", " + literal(random, property) + ", " + literal(random, property) + "]";
      case 7 -> property + (random.nextBoolean() ? " IS NULL" : " IS NOT NULL");
      default -> property + " <= " + literal(random, property);
    };
  }

  /** A value of the property's type, now and then one of another type or null, which the index must answer as the scan does. */
  private static String literal(final Random random, final String property) {
    final int odd = random.nextInt(20);
    if (odd == 0)
      return "null";
    if (odd == 1)
      return "'" + random.nextInt(10) + "'";
    if (odd == 2)
      return String.valueOf(random.nextInt(20) - 5 + 0.5);
    return switch (property) {
      case "a", "e" -> String.valueOf(random.nextInt(24) - 7);
      case "b" -> "'" + (char) ('a' + random.nextInt(9)) + (random.nextBoolean() ? String.valueOf(random.nextInt(5)) : "") + "'";
      case "c" -> String.valueOf((long) random.nextInt(RECORDS * 3) - 1_000);
      default -> String.valueOf(random.nextInt(48) / 4.0 - 3);
    };
  }

  /** Runs {@code sql} with both plans; returns whether the index plan used an index. */
  private boolean compareSelect(final String sql, final List<String> differences) {
    final Statement parsed = ((DatabaseInternal) database).getStatementCache().get(sql);
    final SelectStatement statement = (SelectStatement) parsed;

    final InternalExecutionPlan indexed = statement.createExecutionPlanNoCache(context());
    final InternalExecutionPlan scan = new SelectExecutionPlanner(statement).withoutKeyIndexes().createExecutionPlan(context(), false);
    return compare(sql, indexed, scan, sql.contains("ORDER BY"), differences);
  }

  private boolean compareMatch(final String match, final List<String> differences) {
    final MatchStatement statement = (MatchStatement) ((DatabaseInternal) database).getStatementCache().get(match);
    final InternalExecutionPlan indexed = new MatchExecutionPlanner(statement).createExecutionPlan(context());
    final InternalExecutionPlan scan = new MatchExecutionPlanner(statement).withoutKeyIndexes().createExecutionPlan(context());
    return compare(match, indexed, scan, false, differences);
  }

  private boolean compare(final String statement, final InternalExecutionPlan indexed, final InternalExecutionPlan scan,
      final boolean ordered, final List<String> differences) {
    final String plan = indexed.prettyPrint(0, 2);
    final List<String> expected;
    final List<String> actual;
    try {
      expected = rows(new LocalResultSet(scan));
    } catch (final RuntimeException e) {
      // A statement the scan cannot answer either is not a difference
      return false;
    }
    try {
      actual = rows(new LocalResultSet(indexed));
    } catch (final RuntimeException e) {
      differences.add(statement + "\n  index plan failed: " + e + "\n  " + plan);
      return plan.contains("FETCH FROM INDEX");
    }
    if (!ordered) {
      expected.sort(null);
      actual.sort(null);
    }
    if (!expected.equals(actual))
      differences.add(statement + "\n  scan:  " + abbreviate(expected) + "\n  index: " + abbreviate(actual) + "\n  " + plan);
    return plan.contains("FETCH FROM INDEX");
  }

  private static List<String> rows(final LocalResultSet resultSet) {
    final List<String> rows = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext()) {
        final Result row = resultSet.next();
        // An Object local: passed straight to String.valueOf, the generic getProperty would be inferred as char[]
        final Object value = row.getPropertyNames().contains("n") ? row.getProperty("n") : row.getProperty("id");
        rows.add(String.valueOf(value));
      }
    }
    return rows;
  }

  private BasicCommandContext context() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    return context;
  }

  private static String abbreviate(final List<String> rows) {
    return rows.size() <= 12 ? rows.toString() : rows.subList(0, 12) + "... (" + rows.size() + " rows)";
  }

  /*
   * Regression for #12936: a comparison answered other rows with an index on the property than by a scan. The scan read a
   * numeric string ordered against a DATETIME as an epoch count whose precision its digit count tells (issue #5956), while the
   * index lookup could not make a key of it and answered nothing; a DECIMAL compared with a boolean was ordered by the scan by the
   * name of the boolean's class (every row above {@code true}) and answered nothing by the index. Both paths now read the numeric
   * string as the scan did, and match no DECIMAL against a boolean, as no other numeric type does.
   */
  private static final String[] PREDICATES = {
      // from the issue
      "dt > '10'", "dt < '10'", "dt >= '10'", "dt <= '10'", "dt = '5'", "dt > '2023'", "dec > true", "dec >= true", "dec < true",
      "dec <= true", "dec = true",
      // a numeric string of epoch seconds and of epoch milliseconds that names a stored value, as bounds and in BETWEEN
      "dt >= '1704067200'", "dt > '1704067200'", "dt < '1704067200'", "dt <= '1704067200000'", "dt > '1704067200000'",
      "dt BETWEEN '10' AND '1704067200'", "dt > '10' AND dt < '1704067200'",
      // controls that already agreed
      "dt > 10", "dt < 10", "dt = 5", "dt > '2023-06-01 12:00:00'", "dt <= '2024-01-01 00:00:00'", "dec > '1'", "dec < 2", "dec = 1.5",
      "dec > 'a'", "dec BETWEEN 1 AND 2" };

  /**
   * On the second fixture: a DATE key, a DATETIME past 2262 (the last instant a long count of nanoseconds holds), a DATETIME with
   * milliseconds, and an INTEGER beside the DECIMAL.
   */
  private static final String[] EDGE_PREDICATES = {
      // a DATE converts the numeric string to a day on both paths, so its key is not mapped and has to keep agreeing
      "d > '10'", "d < '10'", "d >= '1704067200'", "d > '1704067200'", "d <= '1704067199'", "d < '1704067200000'",
      "d >= '1704067200000000'", "d BETWEEN '10' AND '1704067200'", "d = '10'",
      // a digit string no long holds, and the empty string: no epoch count on either path
      "dt > '99999999999999999999'", "dt < '99999999999999999999'", "d >= '99999999999999999999'", "dt > ''", "dt <= ''",
      // 9999999999 seconds is in 2286, past 2262, the last instant the scan's count of nanoseconds holds (as the row of 2270)
      "dt < '9999999999'", "dt <= '9999999999'", "dt > '9999999999'", "dt >= '9999999999'", "d < '9999999999'",
      "dt < '9223372036'", "dt > '9223372036'",
      // counts of microseconds and nanoseconds carry more than the stored millisecond, and the key the index compares the bound with
      "dt >= '1704067200123999'", "dt > '1704067200123999'", "dt <= '1704067200122999'", "dt >= '1704067200123000001'",
      "dt > '1704067200122999999'", "dt < '1704067200123000001'", "dt <= '1704067200123000001'",
      // a composite index with the numeric string on its range slot
      "k = 1 AND dt > '10'", "k = 1 AND dt < '9999999999'", "k = 1 AND dt >= '1704067200123999'",
      "k = 1 AND dt BETWEEN '10' AND '1704067200123'",
      // a DECIMAL against a boolean answers what an INTEGER does, whatever the operator
      "dec <> true", "n <> true", "dec != false", "dec > false", "n > false" };

  private void createCoercionData() {
    database.transaction(() -> {
      for (final String typeName : new String[] { "Plain2", "Indexed2", "IndexedComposite" }) {
        database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
        database.command("sql", "CREATE PROPERTY " + typeName + ".id INTEGER");
        database.command("sql", "CREATE PROPERTY " + typeName + ".k INTEGER");
        database.command("sql", "CREATE PROPERTY " + typeName + ".d DATE");
        database.command("sql", "CREATE PROPERTY " + typeName + ".dt DATETIME");
        database.command("sql", "CREATE PROPERTY " + typeName + ".n INTEGER");
        database.command("sql", "CREATE PROPERTY " + typeName + ".dec DECIMAL");
        if (typeName.equals("Indexed2"))
          for (final String property : new String[] { "d", "dt", "n", "dec" })
            database.command("sql", "CREATE INDEX ON " + typeName + " (" + property + ") NOTUNIQUE");
        else if (typeName.equals("IndexedComposite"))
          database.command("sql", "CREATE INDEX ON " + typeName + " (k, dt) NOTUNIQUE");
        database.newDocument(typeName).set("id", 1).set("k", 1).set("d", LocalDate.of(1970, 1, 5))
            .set("dt", LocalDateTime.of(2270, 1, 1, 0, 0)).set("n", 1).set("dec", new BigDecimal("1.5")).save();
        database.newDocument(typeName).set("id", 2).set("k", 1).set("d", LocalDate.of(2024, 1, 1))
            .set("dt", LocalDateTime.of(2024, 1, 1, 0, 0, 0, 123_000_000)).set("n", 2).set("dec", new BigDecimal("2.25")).save();
        database.newDocument(typeName).set("id", 3).set("k", 1).set("d", LocalDate.of(1969, 12, 31))
            .set("dt", LocalDateTime.of(1960, 1, 1, 0, 0)).set("n", 0).set("dec", BigDecimal.ZERO).save();
      }
    });
    database.transaction(() -> {
      for (final String typeName : new String[] { "Plain", "Indexed" }) {
        database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
        database.command("sql", "CREATE PROPERTY " + typeName + ".id INTEGER");
        database.command("sql", "CREATE PROPERTY " + typeName + ".dt DATETIME");
        database.command("sql", "CREATE PROPERTY " + typeName + ".dec DECIMAL");
        if (typeName.equals("Indexed")) {
          database.command("sql", "CREATE INDEX ON " + typeName + " (dt) NOTUNIQUE");
          database.command("sql", "CREATE INDEX ON " + typeName + " (dec) NOTUNIQUE");
        }
        database.newDocument(typeName).set("id", 1).set("dt", LocalDateTime.of(2024, 1, 1, 0, 0)).set("dec", new BigDecimal("1.5"))
            .save();
        database.newDocument(typeName).set("id", 2).set("dt", LocalDateTime.of(2023, 6, 1, 12, 0)).set("dec", new BigDecimal("2.25"))
            .save();
        database.newDocument(typeName).set("id", 3).set("dt", LocalDateTime.of(1970, 1, 1, 0, 0, 0, 5_000_000))
            .set("dec", BigDecimal.ZERO).save();
      }
    });
  }

  // Regression: #12936
  @Test
  void indexAnswersWhatTheScanAnswers() {
    createCoercionData();
    final List<String> mismatches = new ArrayList<>();
    for (final String predicate : PREDICATES) {
      final String scan = rowsCoercion("SELECT id FROM Plain WHERE " + predicate);
      final String indexed = rowsCoercion("SELECT id FROM Indexed WHERE " + predicate);
      if (!scan.equals(indexed))
        mismatches.add(predicate + ": scan " + scan + ", index " + indexed);
    }
    assertThat(mismatches).as("predicates answered differently with an index").isEmpty();
  }

  // Regression: #12936
  @Test
  void indexIsUsed() {
    createCoercionData();
    try (final ResultSet result = database.query("sql", "EXPLAIN SELECT id FROM Indexed WHERE dt > '10'")) {
      assertThat(result.next().<String>getProperty("executionPlanAsString")).contains("FETCH FROM INDEX");
    }
  }

  // Regression: #12936
  @Test
  void reportedCases() {
    createCoercionData();
    for (final String typeName : new String[] { "Plain", "Indexed" }) {
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt > '10'")).isEqualTo("[1, 2]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt < '10'")).isEqualTo("[3]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt > '2023'")).isEqualTo("[1, 2]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec > true")).isEqualTo("[]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec >= true")).isEqualTo("[]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec < true")).isEqualTo("[]");
      // 1704067200 is 2024-01-01 00:00:00 in epoch seconds, 1704067200000 the same moment in epoch milliseconds
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt >= '1704067200'")).isEqualTo("[1]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt > '1704067200000'")).isEqualTo("[]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt BETWEEN '10' AND '1704067200'")).isEqualTo("[1, 2]");
    }
  }

  // Regression: #12936
  @Test
  void edgeCasesAnswerWhatTheScanAnswers() {
    createCoercionData();
    final List<String> mismatches = new ArrayList<>();
    for (final String predicate : EDGE_PREDICATES) {
      final String scan = rowsCoercion("SELECT id FROM Plain2 WHERE " + predicate);
      for (final String indexedType : new String[] { "Indexed2", "IndexedComposite" }) {
        final String indexed = rowsCoercion("SELECT id FROM " + indexedType + " WHERE " + predicate);
        if (!scan.equals(indexed))
          mismatches.add(indexedType + " " + predicate + ": scan " + scan + ", index " + indexed);
      }
    }
    assertThat(mismatches).as("predicates answered differently with an index").isEmpty();
  }

  // Regression: #12936
  @Test
  void edgeCasesUseTheIndex() {
    createCoercionData();
    for (final String sql : new String[] { "SELECT id FROM Indexed2 WHERE d > '10'", "SELECT id FROM Indexed2 WHERE dt < '9999999999'",
        "SELECT id FROM IndexedComposite WHERE k = 1 AND dt > '10'" })
      try (final ResultSet result = database.query("sql", "EXPLAIN " + sql)) {
        assertThat(result.next().<String>getProperty("executionPlanAsString")).as(sql).contains("FETCH FROM INDEX");
      }
  }

  // Regression: #12936
  @Test
  void edgeCases() {
    createCoercionData();
    for (final String typeName : new String[] { "Plain2", "Indexed2" }) {
      // the scan compares in nanoseconds: 1704067200123999 microseconds is after 2024-01-01 00:00:00.123, and so is the count of
      // nanoseconds one past it
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt >= '1704067200123999'")).isEqualTo("[1]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt <= '1704067200123999'")).isEqualTo("[2, 3]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt <= '1704067200123000001'")).isEqualTo("[2, 3]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt < '1704067200123000000'")).isEqualTo("[3]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt >= '1704067200123000000'")).isEqualTo("[1, 2]");
      // no epoch count: no row, not an error
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt > '99999999999999999999'")).isEqualTo("[]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dt < '99999999999999999999'")).isEqualTo("[]");
      // a DECIMAL equals no boolean, as an INTEGER does not, and is neither above nor below one
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec <> true")).isEqualTo(rowsCoercion("SELECT id FROM " + typeName + " WHERE n <> true"));
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec <> true")).isEqualTo("[1, 2, 3]");
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec > false")).isEqualTo(rowsCoercion("SELECT id FROM " + typeName + " WHERE n > false"));
      assertThat(rowsCoercion("SELECT id FROM " + typeName + " WHERE dec > false")).isEqualTo("[]");
    }
    assertThat(rowsCoercion("SELECT id FROM IndexedComposite WHERE k = 1 AND dt BETWEEN '10' AND '1704067200123'")).isEqualTo("[2]");
  }

  // Regression: #12936
  /**
   * A ZONED_DATETIME key orders one instant in two zones as two values, by their offset: a bound built from a numeric string would
   * leave some zones of its instant on the other side. The scan compares no ZONED_DATETIME with such a string, so the index has no
   * bound to build and declines.
   */
  @Test
  void zonedDateTimeKeys() {
    createCoercionData();
    database.transaction(() -> {
      for (final String typeName : new String[] { "PlainZoned", "IndexedZoned" }) {
        database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
        database.command("sql", "CREATE PROPERTY " + typeName + ".id INTEGER");
        database.command("sql", "CREATE PROPERTY " + typeName + ".zdt ZONED_DATETIME");
        if (typeName.startsWith("Indexed"))
          database.command("sql", "CREATE INDEX ON " + typeName + " (zdt) NOTUNIQUE");
        // 2024-01-01 00:00:00 UTC, in three zones, and one second later
        final ZonedDateTime utc = ZonedDateTime.of(2024, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
        database.newDocument(typeName).set("id", 1).set("zdt", utc).save();
        database.newDocument(typeName).set("id", 2).set("zdt", utc.withZoneSameInstant(ZoneOffset.ofHours(2))).save();
        database.newDocument(typeName).set("id", 3).set("zdt", utc.withZoneSameInstant(ZoneOffset.ofHours(-5))).save();
        database.newDocument(typeName).set("id", 4).set("zdt", utc.plusSeconds(1).withZoneSameInstant(ZoneId.of("Europe/Rome"))).save();
      }
    });
    final List<String> mismatches = new ArrayList<>();
    for (final String predicate : new String[] { "zdt >= '1704067200'", "zdt <= '1704067200'", "zdt > '1704067200'",
        "zdt < '1704067200'", "zdt BETWEEN '1704067200' AND '1704067200'", "zdt > '1704067200000'", "zdt >= '1704067201'",
        "zdt < '1704067201000000'", "zdt > '99999999999999999999'" }) {
      final String scan = rowsCoercion("SELECT id FROM PlainZoned WHERE " + predicate);
      final String indexed = rowsCoercion("SELECT id FROM IndexedZoned WHERE " + predicate);
      if (!scan.equals(indexed))
        mismatches.add(predicate + ": scan " + scan + ", index " + indexed);
    }
    assertThat(mismatches).as("predicates answered differently with an index").isEmpty();
    // the scan compares no ZONED_DATETIME with a numeric string, and the index declines as it does
    assertThat(rowsCoercion("SELECT id FROM IndexedZoned WHERE zdt <= '1704067200'")).isEqualTo("[]");
    try (final ResultSet result = database.query("sql", "EXPLAIN SELECT id FROM IndexedZoned WHERE zdt >= '1704067200'")) {
      assertThat(result.next().<String>getProperty("executionPlanAsString")).contains("FETCH FROM INDEX");
    }
  }

  // Regression: #12936
  /**
   * The bound takes the class the key reads back as, whichever implementation of DATETIME is configured. The epoch counts below
   * are UTC, and an Instant stores the text of the rowsCoercion in the database's time zone, which defaults to the machine's: the test
   * pins it to UTC, or row 2 lands an hour away from its bound anywhere east or west of it (#13946).
   */
  @Test
  void otherDateTimeImplementations() {
    createCoercionData();
    final LocalSchema schema = (LocalSchema) database.getSchema();
    final ZoneId configuredZone = schema.getZoneId();
    schema.setZoneId(ZoneOffset.UTC);
    try {
      otherDateTimeImplementationsInUtc();
    } finally {
      schema.setZoneId(configuredZone);
    }
  }

  private void otherDateTimeImplementationsInUtc() {
    for (final Class<?> implementation : new Class<?>[] { Instant.class, ZonedDateTime.class }) {
      GlobalConfiguration.DATE_TIME_IMPLEMENTATION.setValue(implementation);
      ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(implementation);
      try {
        final String suffix = implementation.getSimpleName();
        database.transaction(() -> {
          for (final String typeName : new String[] { "Plain" + suffix, "Indexed" + suffix }) {
            database.command("sql", "CREATE DOCUMENT TYPE " + typeName);
            database.command("sql", "CREATE PROPERTY " + typeName + ".id INTEGER");
            database.command("sql", "CREATE PROPERTY " + typeName + ".dt DATETIME");
            if (typeName.startsWith("Indexed"))
              database.command("sql", "CREATE INDEX ON " + typeName + " (dt) NOTUNIQUE");
            database.command("sql", "INSERT INTO " + typeName + " SET id = 1, dt = '2270-01-01 00:00:00'");
            database.command("sql", "INSERT INTO " + typeName + " SET id = 2, dt = '2024-01-01 00:00:00.123'");
            database.command("sql", "INSERT INTO " + typeName + " SET id = 3, dt = '1960-01-01 00:00:00'");
          }
        });
        final List<String> mismatches = new ArrayList<>();
        for (final String predicate : new String[] { "dt > '10'", "dt < '10'", "dt >= '1704067200123'", "dt > '1704067200123'",
            "dt <= '1704067200123999'", "dt < '9999999999'", "dt >= '1704067200123000001'", "dt > '99999999999999999999'" }) {
          final String scan = rowsCoercion("SELECT id FROM Plain" + suffix + " WHERE " + predicate);
          final String indexed = rowsCoercion("SELECT id FROM Indexed" + suffix + " WHERE " + predicate);
          if (!scan.equals(indexed))
            mismatches.add(suffix + " " + predicate + ": scan " + scan + ", index " + indexed);
        }
        assertThat(mismatches).as("predicates answered differently with an index").isEmpty();
        // an Instant reads the string as an epoch count on the scan, a ZonedDateTime is not compared with it
        assertThat(rowsCoercion("SELECT id FROM Indexed" + suffix + " WHERE dt >= '1704067200123'"))
            .isEqualTo(implementation == Instant.class ? "[1, 2]" : "[]");
      } finally {
        GlobalConfiguration.DATE_TIME_IMPLEMENTATION.reset();
        ((DatabaseInternal) database).getSerializer().setDateTimeImplementation(LocalDateTime.class);
      }
    }
  }

  /** The ids the query answers, sorted, or the class of the exception it raised. */
  private String rowsCoercion(final String sql) {
    final TreeSet<Integer> ids = new TreeSet<>();
    try (final ResultSet result = database.query("sql", sql)) {
      while (result.hasNext())
        ids.add(result.next().<Integer>getProperty("id"));
    } catch (final RuntimeException e) {
      return "error " + e.getClass().getSimpleName();
    }
    return ids.toString();
  }
}
