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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.BaseExpression;
import com.arcadedb.query.sql.parser.DeleteStatement;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.GeneratedAlias;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.InCondition;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.UpdateStatement;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for SQL subqueries: a non-correlated subquery compared against is run once, a one-row one-column subquery
 * compared against is read as its value, IN/NOT IN over a subquery
 * compares like the scan, $parent.$current is resolved per outer row, and the subquery source of UPDATE/DELETE is
 * evaluated again only when that is safe.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class SqlSubqueryRegressionTest {
  /**
   * Issue #13179: an uncorrelated subquery read by any operator other than {@code IN} ({@code =}, {@code <}, {@code CONTAINS},
   * {@code BETWEEN}, a projection...) was not lifted into a LET by the planner, so it ran again for every row evaluated. It now
   * runs once per execution, whatever reads it, and answers the same rows as before; a {@code $parent} subquery still runs per row.
   * <p>
   * The subqueries pass their rows through a counting function, so the count is the number of rows the subquery produced over the
   * whole query: one execution of the one-row subquery counts 1, one per outer row counts 100.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class ComparisonSubqueryLift extends TestHelper {
    private static final String        COUNTED = "issue13179Counted";
    private static final int           ROWS    = 100;
    private final        AtomicInteger calls   = new AtomicInteger();

    @Override
    protected void beginTest() {
      functions().register(new SQLFunctionAbstract(COUNTED) {
        @Override
        public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
            final CommandContext context) {
          calls.incrementAndGet();
          return params[0];
        }

        @Override
        public String getSyntax() {
          return COUNTED + "(<value>)";
        }
      });

      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE P");
        database.command("sql", "CREATE DOCUMENT TYPE L");
        for (int i = 0; i < ROWS; i++)
          database.newDocument("P").set("year", i).set("tags", List.of(i, i + 1)).save();
        database.newDocument("L").set("year", 5).save();
      });
    }

    @Override
    protected void endTest() {
      functions().unregister(COUNTED);
    }

    private DefaultSQLFunctionFactory functions() {
      return ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory();
    }

    private List<Integer> years(final String sql) {
      calls.set(0);
      final List<Integer> years = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        rs.forEachRemaining(r -> years.add(r.<Integer>getProperty("year")));
      }
      years.sort(null);
      return years;
    }

    // Regression: #13179
    @Test
    void inStillRunsOnce() {
      assertThat(years("SELECT FROM P WHERE year IN (SELECT issue13179Counted(year) AS year FROM L)")).containsExactly(5);
      assertThat(calls.get()).isEqualTo(1);
    }

    // Regression: #13179
    @Test
    void equalsWithModifierRunsOnce() {
      assertThat(years("SELECT FROM P WHERE year = (SELECT issue13179Counted(year) AS year FROM L).year[0]")).containsExactly(5);
      assertThat(calls.get()).as("the subquery ran once, not once per row").isEqualTo(1);
    }

    // Regression: #13179, #14903
    @Test
    void equalsAgainstTheWholeSubqueryRunsOnce() {
      // One row of one column compares as its value, as arithmetic reads it (issue #14903)
      assertThat(years("SELECT FROM P WHERE year = (SELECT issue13179Counted(year) AS year FROM L)")).containsExactly(5);
      assertThat(calls.get()).as("the subquery ran once, not once per row").isEqualTo(1);
    }

    // Regression: #13179
    @Test
    void lessThanRunsOnce() {
      assertThat(years("SELECT FROM P WHERE year < (SELECT issue13179Counted(year) AS year FROM L).year[0]")).containsExactly(0, 1, 2,
          3, 4);
      assertThat(calls.get()).isEqualTo(1);
    }

    // Regression: #13179
    @Test
    void containsRunsOnce() {
      assertThat(years("SELECT FROM P WHERE tags CONTAINS (SELECT issue13179Counted(year) AS year FROM L).year[0]")).containsExactly(4,
          5);
      assertThat(calls.get()).isEqualTo(1);
    }

    // Regression: #13179
    @Test
    void betweenRunsOnce() {
      assertThat(years("""
          SELECT FROM P WHERE year BETWEEN (SELECT issue13179Counted(year) AS year FROM L).year[0]
                                       AND (SELECT issue13179Counted(year) + 2 AS year FROM L).year[0]""")).containsExactly(5, 6, 7);
      assertThat(calls.get()).as("each of the two subqueries ran once").isEqualTo(2);
    }

    // Regression: #13179
    @Test
    void projectionRunsOnceAndKeepsItsColumnName() {
      calls.set(0);
      int rows = 0;
      try (final ResultSet rs = database.query("sql",
          "SELECT year, (SELECT issue13179Counted(year) AS year FROM L).year[0] AS fromL, (SELECT year FROM L).year[0] FROM P")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.<Integer>getProperty("fromL")).isEqualTo(5);
          assertThat(row.<Integer>getProperty("(SELECT year FROM L).year[0]")).isEqualTo(5);
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(ROWS);
      assertThat(calls.get()).isEqualTo(1);
    }

    // Regression: #13179
    @Test
    void aCachedPlanRunsTheSubqueryOncePerExecution() {
      final String sql = "SELECT FROM P WHERE year = (SELECT issue13179Counted(year) AS year FROM L).year[0]";
      for (int i = 0; i < 3; i++) {
        assertThat(years(sql)).containsExactly(5);
        assertThat(calls.get()).isEqualTo(1);
      }
    }

    // Regression: #13179
    @Test
    void aParentCorrelatedSubqueryStillRunsPerRow() {
      // The counting function is in the subquery's WHERE, so it counts every L row each execution reads: once per outer row
      assertThat(years("""
          SELECT FROM P WHERE year = (SELECT year FROM L WHERE issue13179Counted(year) = $parent.$current.year).year[0]""")).containsExactly(
          5);
      assertThat(calls.get()).as("the correlated subquery ran once per outer row").isEqualTo(ROWS);
    }

    // Regression: #13179
    /**
     * A subquery that reads a variable of the per-record LET is correlated without naming {@code $parent}: it has to see each row's
     * value, so it stays per row. The {@code IN} form, lifted long before #13179, used to run it once with the variable unset and
     * match nothing.
     */
    @Test
    void aSubqueryReadingAPerRecordLetStillRunsPerRow() {
      assertThat(years("SELECT FROM P LET $a = year WHERE year = (SELECT year FROM L WHERE issue13179Counted(year) = $a).year[0]"))
          .containsExactly(5);
      assertThat(calls.get()).isEqualTo(ROWS);

      assertThat(years("SELECT FROM P LET $a = year WHERE year IN (SELECT year FROM L WHERE year = $a)")).containsExactly(5);
    }

    // Regression: #13179
    /**
     * A correlated subquery is computed by a per-record LET, which has to expose the row as {@code $parent.$current} itself: a RID
     * target, unlike a type scan, sets no current row, so the lifted subquery read none.
     */
    @Test
    void aCorrelatedSubqueryOverARidTargetReadsItsRow() {
      final Object rid;
      try (final ResultSet rs = database.query("sql", "SELECT @rid AS rid FROM P WHERE year = 5")) {
        rid = rs.next().getProperty("rid");
      }

      assertThat(years("SELECT FROM " + rid + " WHERE year = (SELECT year FROM $parent.$current).year[0]")).containsExactly(5);
      assertThat(years("SELECT FROM " + rid + " WHERE year IN (SELECT year FROM $parent.$current)")).containsExactly(5);
      try (final ResultSet rs = database.query("sql", "SELECT (SELECT year FROM $parent.$current).year[0] AS y FROM " + rid)) {
        assertThat(rs.next().<Integer>getProperty("y")).isEqualTo(5);
      }
    }
  }

  /**
   * Issue #14903: a sub-query operand of a comparison that answers one row of one column compares as that value, as arithmetic
   * already read it, and one that answers one record compares as that record. {@code n = (SELECT max(n) FROM D)} matched nothing
   * while {@code n = (SELECT max(n) FROM D) + 0} and {@code (SELECT max(n) FROM D) = n} matched the row. A sub-query of no row, of
   * several rows or of several columns is still the list it is.
   */
  @Nested
  class ScalarSubqueryComparison extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE D");
        database.command("sql", "CREATE DOCUMENT TYPE I");
        database.command("sql", "CREATE PROPERTY I.n INTEGER");
        database.command("sql", "CREATE INDEX ON I (n) NOTUNIQUE");
        database.command("sql", "CREATE VERTEX TYPE V");
        database.command("sql", "CREATE EDGE TYPE E");
        for (int i = 0; i < 4; i++) {
          database.command("sql", "INSERT INTO D SET n = ?", i);
          database.command("sql", "INSERT INTO I SET n = ?", i);
          // two properties: a record row is compared as the record, not as one of its properties
          database.command("sql", "CREATE VERTEX V SET n = ?, name = ?", i, "v" + i);
        }
        database.command("sql", "INSERT INTO D SET n = null");
        database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE n = 0) TO (SELECT FROM V WHERE n = 1)");
        database.command("sql", "CREATE EDGE E FROM (SELECT FROM V WHERE n = 1) TO (SELECT FROM V WHERE n = 2)");
      });
    }

    // Regression: #14903
    @Test
    void everyComparisonOperatorReadsTheValue() {
      assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) FROM D)")).containsExactly(3);
      assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) FROM D) + 0")).containsExactly(3);
      assertThat(ns("SELECT n FROM D WHERE n >= (SELECT max(n) FROM D)")).containsExactly(3);
      assertThat(ns("SELECT n FROM D WHERE n > (SELECT min(n) FROM D)")).containsExactly(1, 2, 3);
      assertThat(ns("SELECT n FROM D WHERE n < (SELECT max(n) FROM D)")).containsExactly(0, 1, 2);
      assertThat(ns("SELECT n FROM D WHERE n <= (SELECT min(n) FROM D)")).containsExactly(0);
      assertThat(ns("SELECT n FROM D WHERE n <> (SELECT max(n) FROM D)")).containsExactly(0, 1, 2);
      assertThat(ns("SELECT n FROM D WHERE n != (SELECT max(n) FROM D)")).containsExactly(0, 1, 2);
      assertThat(ns("SELECT n FROM D WHERE n BETWEEN (SELECT min(n) + 1 FROM D) AND (SELECT max(n) - 1 FROM D)")).containsExactly(1, 2);
    }

    // Regression: #14903
    @Test
    void theSideTheSubqueryIsWrittenOnDoesNotMatter() {
      assertThat(ns("SELECT n FROM D WHERE (SELECT max(n) FROM D) = n")).containsExactly(3);
      assertThat(ns("SELECT n FROM D WHERE (SELECT max(n) FROM D) > n")).containsExactly(0, 1, 2);
      assertThat(ns("SELECT n FROM D WHERE n = ((SELECT max(n) FROM D))")).containsExactly(3);
    }

    // Regression: #14903
    @Test
    void aRecordRowComparesAsTheRecord() {
      assertThat(ns("SELECT n FROM D WHERE @rid = (SELECT @rid FROM D WHERE n = 2)")).containsExactly(2);
      assertThat(ns("SELECT n FROM V WHERE @rid = (SELECT FROM V WHERE n = 1)")).containsExactly(1);
      assertThat(ns("SELECT n FROM V WHERE @rid <> (SELECT FROM V WHERE n = 1)")).containsExactly(0, 2, 3);
    }

    // Regression: #14903
    @Test
    void updateAndDeleteSeeTheValue() {
      database.transaction(() -> {
        assertThat(count("UPDATE D SET hit = true WHERE n = (SELECT max(n) FROM D)")).isEqualTo(1L);
        assertThat(count("DELETE FROM E WHERE @out = (SELECT FROM V WHERE n = 0)")).isEqualTo(1L);
      });
      assertThat(ns("SELECT n FROM D WHERE hit = true")).containsExactly(3);
      assertThat(ns("SELECT out.n AS n FROM E")).containsExactly(1);
    }

    // Regression: #14903
    /**
     * The answers on an indexed property are the scan's. A bare sub-query is not an index key: {@code n >= (SELECT ...)} was never
     * served from the index, and neither is a {@code BETWEEN} with a bare sub-query bound now, which is that comparison twice. The
     * index step evaluates a bound as it is, the list of rows, so the index answered no row where the scan answers two.
     */
    @Test
    void anIndexedPropertyAnswersAsTheScan() {
      final String between = "SELECT n FROM I WHERE n BETWEEN (SELECT min(n) + 1 FROM I) AND (SELECT max(n) - 1 FROM I)";
      assertThat(ns("SELECT n FROM I WHERE n = (SELECT max(n) FROM I)")).containsExactly(3);
      assertThat(ns("SELECT n FROM I WHERE n >= (SELECT max(n) - 1 FROM I)")).containsExactly(2, 3);
      assertThat(ns(between)).containsExactly(1, 2);

      for (final String sql : List.of(between, "SELECT n FROM I WHERE n = (SELECT max(n) FROM I)",
          "SELECT n FROM I WHERE n >= (SELECT max(n) - 1 FROM I)"))
        try (final ResultSet rs = database.query("sql", "EXPLAIN " + sql)) {
          assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(sql).doesNotContain("FETCH FROM INDEX");
        }
    }

    // Regression: #14903
    @Test
    void aNullValueIsUnknown() {
      assertThat(ns("SELECT n FROM D WHERE n = (SELECT n FROM D WHERE n IS NULL)")).isEmpty();
      assertThat(ns("SELECT n FROM D WHERE NOT (n = (SELECT n FROM D WHERE n IS NULL))")).isEmpty();
    }

    // Regression: #14903
    /** No row, several rows or several columns: the operand is still the list of rows, which no integer equals. */
    @ParameterizedTest
    @ValueSource(strings = { "SELECT n FROM D WHERE n > 9", "SELECT n FROM D WHERE n > 1", "SELECT n, 1 AS x FROM D WHERE n = 2" })
    void anyOtherAnswerIsStillTheListOfRows(final String subquery) {
      assertThat(ns("SELECT n FROM D WHERE n = (" + subquery + ")")).isEmpty();
    }

    // Regression: #14903
    @Test
    void theModifierFormsAreUnchanged() {
      assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) AS m FROM D).m[0]")).containsExactly(3);
      assertThat(ns("SELECT n FROM D WHERE n = (SELECT max(n) AS m FROM D)[0].m")).containsExactly(3);
      assertThat(ns("SELECT n FROM D WHERE n IN (SELECT n FROM D WHERE n > 1)")).containsExactly(2, 3);
    }

    // Regression: #14903
    /** A LET variable is the value it holds, the list of rows: only a sub-query written as the operand is read as its one row. */
    @Test
    void aLetVariableHoldingTheRowsIsStillTheList() {
      assertThat(ns("SELECT n FROM D LET $m = (SELECT max(n) AS m FROM D) WHERE n = $m")).isEmpty();
      assertThat(ns("SELECT n FROM D LET $m = (SELECT max(n) AS m FROM D) WHERE n = $m[0].m")).containsExactly(3);
    }

    // Regression: #14903
    @Test
    void likeAndIlikeReadTheValue() {
      assertThat(ns("SELECT n FROM V WHERE name LIKE (SELECT name FROM V WHERE n = 2)")).containsExactly(2);
      assertThat(ns("SELECT n FROM V WHERE name ILIKE (SELECT name.toUpperCase() AS p FROM V WHERE n = 2)")).containsExactly(2);
      // several rows: the list of rows, which no name is like
      assertThat(ns("SELECT n FROM V WHERE name LIKE (SELECT name FROM V WHERE n > 1)")).isEmpty();
      assertThat(ns("SELECT n FROM V WHERE name ILIKE (SELECT name FROM V WHERE n > 1)")).isEmpty();
    }

    // Regression: #14903
    /** The filter of a MATCH node evaluates the same comparison, so it reads the one row as the value too. */
    @Test
    void aMatchFilterReadsTheValue() {
      assertThat(ns("MATCH {type: V, as: v, where: (n = (SELECT max(n) FROM V))} RETURN v.n AS n")).containsExactly(3);
      assertThat(ns("MATCH {type: V, as: v, where: ((SELECT min(n) FROM V) < n)} RETURN v.n AS n")).containsExactly(1, 2, 3);
    }

    // Regression: #14903
    /**
     * A condition evaluated against a record rather than a row (the {@code Identifiable} overload of the comparison), with the
     * sub-query run where it is read, not lifted by a planner: it reads the one row as the value too.
     */
    @Test
    void aConditionEvaluatedOnARecordReadsTheValue() {
      final SQLAntlrParser parser = new SQLAntlrParser(database);
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      database.transaction(() -> {
        final MutableDocument top = database.newDocument("D").set("n", 3);
        final MutableDocument other = database.newDocument("D").set("n", 1);
        assertThat(parser.parseCondition("n = (SELECT max(n) FROM D)").matchesFilters(top, context)).isTrue();
        assertThat(parser.parseCondition("(SELECT max(n) FROM D) = n").matchesFilters(top, context)).isTrue();
        assertThat(parser.parseCondition("n = (SELECT max(n) FROM D)").matchesFilters(other, context)).isFalse();
        assertThat(parser.parseCondition("n BETWEEN (SELECT min(n) FROM D) AND (SELECT min(n) + 1 FROM D)").matchesFilters(other, context))
            .isTrue();
      });
    }

    private List<Integer> ns(final String sql) {
      final List<Integer> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        rs.forEachRemaining(r -> values.add(r.<Integer>getProperty("n")));
      }
      values.sort(null);
      return values;
    }

    private long count(final String sql) {
      try (final ResultSet rs = database.command("sql", sql)) {
        return rs.next().<Number>getProperty("count").longValue();
      }
    }
  }

  /**
   * {@code x IN (SELECT ...)} and {@code x NOT IN (SELECT ...)} over a sub-query that does not read the outer row are answered
   * from a membership built once per execution instead of walking every sub-query row for every outer row (issue #12736). These
   * tests pin the answers, which must not move: strings, numbers of different classes, NULL rows under three-valued logic, an
   * empty sub-query, rows of several columns, records and RIDs, rows holding a collection, a sub-query mixing strings and
   * numbers, a bound left operand, and a correlated sub-query, whose rows change from one outer row to the next.
   */
  @Nested
  class InSubQueryMembership extends TestHelper {

    /**
     * Rows of L besides 'a' and 'c', and the padding of T and SM: with them the sub-query is well past the size below which its
     * rows are scanned (32, {@code InCondition.ROWS_PROBE_MIN_SIZE}).
     */
    private static final int LARGE_PADDING_ROWS = 40;

    @Override
    protected void beginTest() {
      final DocumentType p = database.getSchema().createDocumentType("P");
      p.createProperty("id", Type.INTEGER);
      p.createProperty("name", Type.STRING);
      p.createProperty("num", Type.INTEGER);
      p.createProperty("dbl", Type.DOUBLE);
      p.createProperty("ref", Type.LINK);

      final DocumentType s = database.getSchema().createDocumentType("S");
      s.createProperty("sname", Type.STRING);
      s.createProperty("slong", Type.LONG);
      s.createProperty("sdbl", Type.DOUBLE);
      s.createProperty("sint", Type.INTEGER);

      database.getSchema().createDocumentType("SN").createProperty("sname", Type.STRING);
      database.getSchema().createDocumentType("SM");
      database.getSchema().createDocumentType("T").createProperty("tags", Type.LIST);

      // Enough rows for the sub-query to be probed rather than scanned: S and SN above stay below that size, SM and T are padded
      // past it below, so the probe has to decline their rows (mixed kinds, collections) and leave them to the scan
      final DocumentType l = database.getSchema().createDocumentType("L");
      l.createProperty("lname", Type.STRING);
      l.createProperty("lnull", Type.STRING);
      l.createProperty("llong", Type.LONG);
      l.createProperty("ldbl", Type.DOUBLE);

      database.transaction(() -> {
        for (int i = 0; i < LARGE_PADDING_ROWS; i++)
          database.newDocument("L").set("lname", "pad" + i).set("lnull", i == 7 ? null : "pad" + i).set("llong", 1000L + i)
              .set("ldbl", 1000.5 + i).save();
        database.newDocument("L").set("lname", "a").set("lnull", "a").set("llong", 1L).set("ldbl", 1.0).save();
        database.newDocument("L").set("lname", "c").set("lnull", "c").set("llong", 3L).set("ldbl", 2.5).save();
      });

      database.transaction(() -> {
        final RID s1 = source("a", 1L, 1.0, 2);
        final RID s2 = source("c", 3L, 2.5, 3);
        final RID s3 = source("zz", 99L, 99.0, 100);

        outer(1, "a", 1, 1.0, s1);
        outer(2, "b", 2, 2.5, s2);
        outer(3, "c", 3, 3.0, s3);
        outer(4, "d", 4, 4.0, null);
        outer(5, null, null, null, null);
        outer(6, "e", 5, 5.0, null);

        database.command("sql", "INSERT INTO SN SET sname = 'a'");
        database.command("sql", "INSERT INTO SN SET sname = null");
        database.command("sql", "INSERT INTO SN SET sname = 'c'");

        database.command("sql", "INSERT INTO SM SET v = 'a'");
        database.command("sql", "INSERT INTO SM SET v = 3");

        database.command("sql", "INSERT INTO T SET tags = ['a', 'b']");

        // Padding that matches no outer row: the answers stay those of the rows above
        for (int i = 0; i < LARGE_PADDING_ROWS; i++) {
          database.newDocument("SM").set("v", "pad" + i).save();
          database.newDocument("T").set("tags", List.of("pad" + i, "pad" + (i + 1))).save();
        }
      });
    }

    // Regression: #12736
    @Test
    void stringsInAndNotIn() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT sname FROM S)")).containsExactly(1, 3);
      // The NULL name is UNKNOWN against a non-empty sub-query, so NOT IN leaves it out as well
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT sname FROM S)")).containsExactly(2, 4, 6);
    }

    // Regression: #12736
    /**
     * The answers of the small sub-queries above, over a sub-query large enough to be answered from the probe: a probe that
     * disagreed with the scan would move them.
     */
    @Test
    void aLargeSubQueryAnswersLikeTheScan() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT lname FROM L)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT lname FROM L)")).containsExactly(2, 4, 6);

      // INTEGER property against LONG rows, and against DOUBLE rows (1.0, 2.5, 1000.5, ...)
      assertThat(ids("SELECT id FROM P WHERE num IN (SELECT llong FROM L)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE num NOT IN (SELECT llong FROM L)")).containsExactly(2, 4, 6);
      assertThat(ids("SELECT id FROM P WHERE num IN (SELECT ldbl FROM L)")).containsExactly(1);
      assertThat(ids("SELECT id FROM P WHERE num NOT IN (SELECT ldbl FROM L)")).containsExactly(2, 3, 4, 6);
      // DOUBLE property against LONG rows (1, 3, 1000, ...)
      assertThat(ids("SELECT id FROM P WHERE dbl IN (SELECT llong FROM L)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE dbl NOT IN (SELECT llong FROM L)")).containsExactly(2, 4, 6);

      // A NULL row makes every miss UNKNOWN
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT lnull FROM L)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT lnull FROM L)")).isEmpty();

      // A bound left operand is converted to the row type, as for "="
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT llong FROM L)", Map.of("v", "3"))).containsExactly(1, 2, 3, 4, 5, 6);
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT llong FROM L)", Map.of("v", 4.0))).isEmpty();
      assertThat(ids("SELECT id FROM P WHERE :v NOT IN (SELECT lname FROM L)", Map.of("v", "q"))).containsExactly(1, 2, 3, 4, 5, 6);
    }

    // Regression: #12736
    @Test
    void numbersOfDifferentClassesCompareByValue() {
      // INTEGER property against LONG rows
      assertThat(ids("SELECT id FROM P WHERE num IN (SELECT slong FROM S)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE num NOT IN (SELECT slong FROM S)")).containsExactly(2, 4, 6);
      // INTEGER property against DOUBLE rows (1.0, 2.5, 99.0)
      assertThat(ids("SELECT id FROM P WHERE num IN (SELECT sdbl FROM S)")).containsExactly(1);
      assertThat(ids("SELECT id FROM P WHERE num NOT IN (SELECT sdbl FROM S)")).containsExactly(2, 3, 4, 6);
      // DOUBLE property against INTEGER rows (2, 3, 100)
      assertThat(ids("SELECT id FROM P WHERE dbl IN (SELECT sint FROM S)")).containsExactly(3);
      assertThat(ids("SELECT id FROM P WHERE dbl NOT IN (SELECT sint FROM S)")).containsExactly(1, 2, 4, 6);
    }

    // Regression: #12736
    @Test
    void aNullRowMakesAMissUnknown() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT sname FROM SN)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT sname FROM SN)")).isEmpty();
    }

    // Regression: #12736
    @Test
    void anEmptySubQueryMatchesNothingAndExcludesNothing() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT sname FROM S WHERE sname = 'nothing')")).isEmpty();
      // Empty is FALSE even for the NULL name, so its negation keeps every row
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT sname FROM S WHERE sname = 'nothing')"))
          .containsExactly(1, 2, 3, 4, 5, 6);
    }

    // Regression: #12736
    @Test
    void rowsOfSeveralColumnsCompareThroughTheirFirstColumn() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT sname, slong FROM S)")).containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT sname, slong FROM S)")).containsExactly(2, 4, 6);
    }

    // Regression: #12736
    @Test
    void recordsAndRids() {
      assertThat(ids("SELECT id FROM P WHERE @rid IN (SELECT @rid FROM P WHERE num < 3)")).containsExactly(1, 2);
      assertThat(ids("SELECT id FROM P WHERE @rid NOT IN (SELECT @rid FROM P WHERE num < 3)")).containsExactly(3, 4, 5, 6);
      assertThat(ids("SELECT id FROM P WHERE ref IN (SELECT @rid FROM S WHERE sname <> 'zz')")).containsExactly(1, 2);
      // A NULL link is UNKNOWN against a non-empty sub-query
      assertThat(ids("SELECT id FROM P WHERE ref NOT IN (SELECT @rid FROM S WHERE sname <> 'zz')")).containsExactly(3);
      // Whole records as rows
      assertThat(ids("SELECT id FROM P WHERE ref IN (SELECT FROM S WHERE sname = 'a')")).containsExactly(1);
      assertThat(ids("SELECT id FROM P WHERE ref NOT IN (SELECT FROM S WHERE sname = 'a')")).containsExactly(2, 3);
    }

    // Regression: #12736
    @Test
    void aRowHoldingACollectionMatchesItsItems() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT tags FROM T)")).containsExactly(1, 2);
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT tags FROM T)")).containsExactly(3, 4, 6);
    }

    // Regression: #12736
    @Test
    void aSubQueryMixingStringsAndNumbers() {
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT v FROM SM)")).containsExactly(1);
      assertThat(ids("SELECT id FROM P WHERE num IN (SELECT v FROM SM)")).containsExactly(3);
      assertThat(ids("SELECT id FROM P WHERE num NOT IN (SELECT v FROM SM)")).containsExactly(1, 2, 4, 6);
    }

    // Regression: #12736
    @Test
    void aBoundLeftOperandIsConvertedToTheRowType() {
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT sname FROM S)", Map.of("v", "a"))).containsExactly(1, 2, 3, 4, 5, 6);
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT sname FROM S)", Map.of("v", "q"))).isEmpty();
      assertThat(ids("SELECT id FROM P WHERE :v NOT IN (SELECT sname FROM S)", Map.of("v", "q"))).containsExactly(1, 2, 3, 4, 5, 6);
      // A string searched among numbers is converted, as for "="
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT slong FROM S)", Map.of("v", "3"))).containsExactly(1, 2, 3, 4, 5, 6);
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT slong FROM S)", Map.of("v", 3))).containsExactly(1, 2, 3, 4, 5, 6);
      assertThat(ids("SELECT id FROM P WHERE :v IN (SELECT slong FROM S)", Map.of("v", 4.0))).isEmpty();
    }

    // Regression: #12736
    @Test
    void aCorrelatedSubQueryIsReadForEveryOuterRow() {
      // Row 1 reads ['a'], row 3 reads ['c']: reusing row 1's rows for row 3 would lose it
      assertThat(ids("SELECT id FROM P WHERE name IN (SELECT sname FROM S WHERE slong = $parent.$current.num)"))
          .containsExactly(1, 3);
      assertThat(ids("SELECT id FROM P WHERE name NOT IN (SELECT sname FROM S WHERE slong = $parent.$current.num)"))
          .containsExactly(2, 4, 5, 6);

      // The same over rows past the probe size: every outer row is handed a different list, so the list of row 1 ('a' and the
      // padding) must not answer row 3 ('c' and the padding)
      final String correlated = "(SELECT lname FROM L WHERE llong = $parent.$current.num OR llong >= 1000)";
      assertThat(ids("SELECT id FROM P WHERE name IN " + correlated)).containsExactly(1, 3);
      // Row 5 has a NULL name against a non-empty list: UNKNOWN, so NOT IN leaves it out
      assertThat(ids("SELECT id FROM P WHERE name NOT IN " + correlated)).containsExactly(2, 4, 6);
    }

    // Regression: #12736
    @Test
    void aSecondExecutionReadsTheSubQueryAgain() {
      final String sql = "SELECT id FROM P WHERE name IN (SELECT sname FROM S)";
      assertThat(ids(sql)).containsExactly(1, 3);
      database.transaction(() -> database.command("sql", "INSERT INTO S SET sname = 'd'"));
      assertThat(ids(sql)).containsExactly(1, 3, 4);

      // The same over a probed sub-query: the probe of the first execution must not answer the second
      final String large = "SELECT id FROM P WHERE name IN (SELECT lname FROM L)";
      assertThat(ids(large)).containsExactly(1, 3);
      database.transaction(() -> database.command("sql", "INSERT INTO L SET lname = 'e'"));
      assertThat(ids(large)).containsExactly(1, 3, 6);
    }

    // Regression: #12736
    /**
     * The rows of an uncorrelated sub-query are read to build the membership, then never again: before the fix every outer row
     * walked all of them. Counted on the rows themselves, so no timing is involved. The list must stay at 32 rows or more: a
     * shorter one is scanned on purpose, since building the probe would cost more than the scan it saves.
     */
    @Test
    void theRowsOfTheSameSubQueryAreNotReadAgainForEveryOuterRow() {
      final int[] reads = new int[1];
      final List<Result> rows = new ArrayList<>();
      for (int i = 0; i < 50; i++)
        // Not the exact ResultInternal class, so every read of the row goes through one of the methods counted here
        rows.add(new ResultInternal(Map.of("sname", "v" + i)) {
          @Override
          public boolean isElement() {
            reads[0]++;
            return super.isElement();
          }

          @Override
          public Set<String> getPropertyNames() {
            reads[0]++;
            return super.getPropertyNames();
          }

          @Override
          public <T> T getProperty(final String name) {
            reads[0]++;
            return super.getProperty(name);
          }
        });

      final String alias = GeneratedAlias.PREFIX + "SUBQUERY$$$_0";
      final InCondition in = new InCondition();
      in.left = new Expression(new Identifier("name"));
      in.rightMathExpression = new BaseExpression(new Identifier(alias));

      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      context.setVariable(alias, rows);

      assertThat(in.evaluate(new ResultInternal(Map.of("name", "v7")), context)).isTrue();
      assertThat(in.evaluate(new ResultInternal(Map.of("name", "miss")), context)).isFalse();
      final int readsAfterTwoOuterRows = reads[0];
      assertThat(readsAfterTwoOuterRows).as("the first outer rows still read the sub-query rows").isPositive();

      for (int i = 0; i < 100; i++)
        assertThat(in.evaluate(new ResultInternal(Map.of("name", "v" + i)), context)).isEqualTo(i < 50);

      assertThat(reads[0]).as("further outer rows are answered without reading the sub-query rows again")
          .isEqualTo(readsAfterTwoOuterRows);
    }

    private RID source(final String sname, final long slong, final double sdbl, final int sint) {
      final MutableDocument doc = database.newDocument("S");
      doc.set("sname", sname).set("slong", slong).set("sdbl", sdbl).set("sint", sint).save();
      return doc.getIdentity();
    }

    private void outer(final int id, final String name, final Integer num, final Double dbl, final RID ref) {
      database.newDocument("P").set("id", id).set("name", name).set("num", num).set("dbl", dbl).set("ref", ref).save();
    }

    private List<Integer> ids(final String sql) {
      return ids(sql, Map.of());
    }

    private List<Integer> ids(final String sql, final Map<String, Object> params) {
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql, params)) {
        while (rs.hasNext())
          ids.add(rs.next().<Integer>getProperty("id"));
      }
      ids.sort(null);
      return ids;
    }
  }

  /**
   * Regression test for #12287: a correlated subquery reading {@code $parent.$current} answered nothing (1) as a per-record
   * LET when the outer rows came from an index, because {@code $current} still held the index entry, and (2) as the right
   * side of {@code IN}, because the lifted subquery alias was planned as an index key or filter ahead of the LET computing it.
   * Every statement runs on D (NOTUNIQUE index on k) and on N (same records, no index): both must give the same answer.
   */
  @Nested
  class CorrelatedParentCurrent extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        for (final String type : List.of("D", "N")) {
          database.getSchema().createDocumentType(type).createProperty("k", Integer.class);
          for (int k = 0; k < 3; k++)
            database.newDocument(type).set("k", k).save();
        }
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "D", "k");
      });
    }

    // Regression: #12287
    @Test
    void letSubqueryAfterIndexFetch() {
      check("SELECT k, $x.size() AS s FROM %s LET $x = (SELECT k FROM %s WHERE k >= $parent.$current.k) WHERE k < 2 ORDER BY k",
          List.of("0:3", "1:2"));
      check("SELECT k, $x.size() AS s FROM %s LET $x = (SELECT k FROM %s WHERE k = $parent.$current.k) WHERE k = 1", List.of("1:1"));
    }

    // Regression: #12287
    @Test
    void inCorrelatedSubquery() {
      check("SELECT k FROM %s WHERE k IN (SELECT k FROM %s WHERE k = $parent.$current.k) ORDER BY k", List.of("0", "1", "2"));
      check("SELECT k FROM %s WHERE k + 0 < 2 AND k IN (SELECT k FROM %s WHERE k = $parent.$current.k) ORDER BY k", List.of("0", "1"));
      check("SELECT k FROM %s WHERE k < 2 AND k IN (SELECT k FROM %s WHERE k = $parent.$current.k) ORDER BY k", List.of("0", "1"));
      check("SELECT k FROM %s WHERE k = 1 AND k IN (SELECT k FROM %s WHERE k = $parent.$current.k) ORDER BY k", List.of("1"));
    }

    // Regression: #12287
    @Test
    void inCorrelatedAndNonCorrelatedSubquery() {
      // one lifted sub-query is computed once (global LET), the other once per record: only the second one is late
      check("SELECT k FROM %s WHERE k IN (SELECT k FROM %s WHERE k >= $parent.$current.k) AND k IN (SELECT k FROM %s WHERE k <= 1) ORDER BY k",
          List.of("0", "1"));
    }

    // Regression: #12287
    @Test
    void correlatedSubqueryAsAnOperandOrAMethodTarget() {
      // shapes that already answered: they must keep doing so now that a correlated alias is no longer early calculated
      check("SELECT k FROM %s WHERE k < 2 AND (SELECT k FROM %s WHERE k = $parent.$current.k).size() > 0 ORDER BY k", List.of("0", "1"));
      check("SELECT k FROM %s WHERE k >= (SELECT k FROM %s WHERE k = $parent.$current.k)[0].k ORDER BY k", List.of("0", "1", "2"));
      check("SELECT k FROM %s WHERE k > (SELECT k FROM %s WHERE k = $parent.$current.k - 1)[0].k ORDER BY k", List.of("1", "2"));
    }

    // Regression: #12287
    @Test
    void nonCorrelatedInKeepsItsIndexFetch() {
      // only a sub-query that reads the outer row is late: one that does not is computed up front and stays an index key
      assertThat(plan("SELECT k FROM D WHERE k IN (SELECT k FROM D WHERE k < 2)")).contains("FETCH FROM INDEX D[k]");
      assertThat(plan("SELECT k FROM D WHERE k IN (SELECT k FROM D WHERE k = $parent.$current.k)")).doesNotContain("FETCH FROM INDEX");
    }

    // Regression: #12287
    @Test
    void aliasIsMatchedAsAWholeWord() {
      final String alias = "_$$$SUBQUERY$$$_1";
      assertThat(SelectExecutionPlanner.mentionsWord("k IN _$$$SUBQUERY$$$_1", alias)).isTrue();
      assertThat(SelectExecutionPlanner.mentionsWord("_$$$SUBQUERY$$$_1.size() > 0", alias)).isTrue();
      assertThat(SelectExecutionPlanner.mentionsWord("k IN _$$$SUBQUERY$$$_10", alias)).isFalse();
      assertThat(SelectExecutionPlanner.mentionsWord("k IN x_$$$SUBQUERY$$$_1", alias)).isFalse();
      assertThat(SelectExecutionPlanner.mentionsWord("k IN _$$$SUBQUERY$$$_10 AND j = _$$$SUBQUERY$$$_1", alias)).isTrue();
      assertThat(SelectExecutionPlanner.mentionsWord("k = 1", alias)).isFalse();
    }

    private String plan(final String sql) {
      try (final ResultSet rs = database.query("sql", "EXPLAIN " + sql)) {
        return rs.next().getProperty("executionPlanAsString");
      }
    }

    private void check(final String template, final List<String> expected) {
      assertThat(rows(template.replace("%s", "D"))).as("indexed").isEqualTo(expected);
      assertThat(rows(template.replace("%s", "N"))).as("no index").isEqualTo(expected);
    }

    private List<String> rows(final String sql) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.hasProperty("s") ? r.getProperty("k") + ":" + r.getProperty("s") : String.valueOf((Object) r.getProperty("k")));
        }
      }
      return out;
    }
  }

  /**
   * Issue #12593: which SELECT sources of an UPDATE or a DELETE have their predicates evaluated again on the record a row names. A row
   * that carries the {@code @rid} is evaluated again on every record, contended or not, so a source whose predicates cannot be evaluated
   * again on the record with the same answer must keep its rows as they were read: a built-in that answers differently from one call to
   * the next would drop records the source selected ({@code UPDATE (SELECT @rid FROM R WHERE randomInt(10) = 0)} updated about one row
   * in a hundred instead of one in ten), a {@code $parent} read resolves against the UPDATE's context and not the subquery's, and a row
   * of an index or of the schema is not made of the record it names.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class SubquerySourceReevaluation extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("sqlscript", "CREATE DOCUMENT TYPE R; CREATE PROPERTY R.k STRING; CREATE INDEX ON R (k) UNIQUE");
      database.transaction(() -> database.command("sql", "INSERT INTO R SET k = 'r0', n = 0").close());
    }

    // Regression: #12593
    @Test
    void aSelectOfATypeWithAWhereIsEvaluatedAgain() {
      assertThat(ofUpdate("UPDATE (SELECT @rid, claimed FROM R WHERE k = 'r0') SET claimed = 'B' WHERE claimed IS NULL")).isNotNull();
      assertThat(ofUpdate("UPDATE (SELECT FROM R WHERE claimed IS NULL) SET claimed = 'B'")).isNotNull();
      assertThat(ofDelete("DELETE FROM (SELECT @rid, claimed FROM R WHERE k = 'r0') WHERE claimed IS NULL")).isNotNull();
      // deterministic built-ins are evaluated again like any other expression
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM R WHERE k.toUpperCase() = 'R0' AND abs(n) = 0) SET claimed = 'B'")).isNotNull();
    }

    // Regression: #12593
    @Test
    void nothingToEvaluateAgainWithoutAWhere() {
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM R) SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE R SET n = 1 WHERE k = 'r0'")).isNull();
    }

    // Regression: #12593
    @Test
    void aBuiltInThatAnswersDifferentlyFromOneCallToTheNextKeepsTheRowsAsRead() {
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM R WHERE randomInt(10) = 0) SET sampled = true")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid, randomInt(10) AS dice FROM R) SET sampled = true WHERE dice = 0")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid, claimed FROM R WHERE k = 'r0') SET sampled = true WHERE randomInt(10) = 0")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid, uuid() AS u FROM R WHERE k = 'r0') SET n = 1 WHERE u IS NOT NULL")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM R WHERE sysdate() > date('2000-01-01', 'yyyy-MM-dd')) SET n = 1")).isNull();
      assertThat(ofDelete("DELETE FROM (SELECT @rid FROM R WHERE randomInt(10) = 0)")).isNull();
    }

    // Regression: #12593
    @Test
    void aSelectThatReadsTheEnclosingStatementKeepsTheRowsAsRead() {
      // in the WHERE of the SELECT, not only in its projection
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM R WHERE k = $parent.$current.k) SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid, $parent.x AS x FROM R WHERE k = 'r0') SET n = 1")).isNull();
    }

    // Regression: #12593
    @Test
    void aSourceWhoseRowsAreNotMadeOfTheRecordKeepsTheRowsAsRead() {
      assertThat(ofUpdate("UPDATE (SELECT rid AS `@rid` FROM index:`R[k]` WHERE key = 'r0') SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid, count(*) AS c FROM R WHERE k = 'r0' GROUP BY @rid) SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid, count(*) AS c FROM R WHERE k = 'r0') SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT expand(@this) FROM R WHERE k = 'r0') SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM (SELECT FROM R) WHERE k = 'r0') SET n = 1")).isNull();
      assertThat(ofUpdate("UPDATE (SELECT @rid FROM R LET $x = 1 WHERE k = 'r0') SET n = 1")).isNull();
    }

    // Regression: #12593
    /** The excluded sources still write: their rows stand as they were read. */
    @Test
    void anExcludedSourceStillWrites() {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("sql",
            "UPDATE (SELECT @rid FROM R WHERE k = 'r0' AND randomInt(1) = 0) SET n = 7")) {
          assertThat(((Number) rs.next().getProperty("count")).longValue()).isEqualTo(1L);
        }
      });
      try (final ResultSet rs = database.query("sql", "SELECT n FROM R WHERE k = 'r0'")) {
        assertThat(((Number) rs.next().getProperty("n")).intValue()).isEqualTo(7);
      }
    }

    private SubquerySourceSelection ofUpdate(final String sql) {
      final UpdateStatement update = (UpdateStatement) parse(sql);
      return SubquerySourceSelection.of(update.getTarget(), update.getWhereClause(), context());
    }

    private SubquerySourceSelection ofDelete(final String sql) {
      final DeleteStatement delete = (DeleteStatement) parse(sql);
      return SubquerySourceSelection.of(delete.getFromClause(), delete.getWhereClause(), context());
    }

    private Statement parse(final String sql) {
      return ((DatabaseInternal) database).getStatementCache().get(sql);
    }

    private BasicCommandContext context() {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      return context;
    }
  }

  /**
   * A LET subquery reads the outer record through {@code $parent.$current} whatever fetched the outer rows (issue #12301). After an
   * index fetch, $current was the index entry ({key, rid}), so {@code $parent.$current.id} was null and every LET found nothing.
   */
  @Nested
  class LetParentAfterIndexFetch extends TestHelper {
    /** How the rows of an index fetch were loaded, as the executed plan says it. */
    private enum Served {
      /** The planner built no fallback: the records are loaded as the index entries come, and the plan says nothing. */
      INDEX_ORDER,
      /** The index entries were all read first, then the records loaded in physical order by the calling thread. */
      PHYSICAL_ORDER,
      /** The same load, shared by the workers of a parallel scan. */
      PARALLEL_PHYSICAL_ORDER,
      /** The range holds a large share of the type: a scan of the type filtered by the key condition. */
      FULL_SCAN
    }

    private static final int    RECORDS = 3_000;
    private static final String SELECT  = "SELECT id, $n AS nxt FROM T LET $n = (SELECT name FROM T WHERE id = $parent.$current.id + 1) ";

    @Override
    protected void beginTest() {
      database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 4");
      database.command("sql", "CREATE PROPERTY T.id INTEGER");
      database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE S EXTENDS T");
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument(i % 5 == 4 ? "S" : "T").set("id", i).set("name", "n" + i).save();
      });
      database.transaction(() -> database.command("sql", "DELETE FROM T WHERE id = 11"));
    }

    // Regression: #12301
    @Test
    void anIndexedWhereGivesTheLetItsOuterRecord() {
      assertRows("WHERE id < 40", i -> i < 40, false, Served.INDEX_ORDER);
      assertRows("WHERE id = 10", i -> i == 10, false, Served.INDEX_ORDER);
      assertRows("WHERE id IN [5, 10, 2999]", i -> i == 5 || i == 10 || i == 2999, false, Served.INDEX_ORDER);
      // most of the type, but nothing re-sorts the rows: the planner offers the physical-order load and the scan only to an
      // aggregation or to an ORDER BY the index does not serve, so this stays in index order
      assertRows("WHERE id >= 5", i -> i >= 5, false, Served.INDEX_ORDER);
    }

    // Regression: #12301
    @Test
    void anIndexOrderedWalkGivesTheLetItsOuterRecord() {
      assertRows("ORDER BY id LIMIT 30", i -> i < 31, true, Served.INDEX_ORDER);
      assertRows("WHERE id < 100 ORDER BY id DESC", i -> i < 100, true, Served.INDEX_ORDER);
    }

    // Regression: #12301
    @Test
    void aSequentialPhysicalOrderLoadGivesTheLetItsOuterRecord() {
      // ORDER BY name is not served by the index, so the records are loaded in physical order. With parallel scans off it is the
      // calling thread that loads them, after it read every index entry
      withParallelScan(false, () -> {
        assertRows("WHERE id < 40 ORDER BY name", i -> i < 40, false, Served.PHYSICAL_ORDER);
        assertRows("WHERE id < 800 ORDER BY name", i -> i < 800, false, Served.PHYSICAL_ORDER);
      });
    }

    // Regression: #12301
    @Test
    void aParallelPhysicalOrderLoadGivesTheLetItsOuterRecord() {
      // Default settings: the load is shared by the workers of a parallel scan as soon as the range spans two buckets, whatever the
      // cores of the machine (the entries of a bucket are one slice). The rows are handed to the calling thread, which sets $current
      assertRows("WHERE id < 40 ORDER BY name", i -> i < 40, false, Served.PARALLEL_PHYSICAL_ORDER);
    }

    // Regression: #12301
    @Test
    void aFullScanFallbackGivesTheLetItsOuterRecord() {
      // a range this wide gives way to a scan of the type, which sets $current itself
      assertRows("WHERE id >= 5 ORDER BY name", i -> i >= 5, false, Served.FULL_SCAN);
    }

    // Regression: #12301
    @Test
    void theSameStatementWithoutTheIndexAgrees() {
      assertThat(rows(SELECT + "WHERE id < 40")).containsExactlyInAnyOrderElementsOf(rows(SELECT + "WHERE id + 0 < 40"));
    }

    private void withParallelScan(final boolean enabled, final Runnable body) {
      final boolean before = database.getConfiguration().getValueAsBoolean(GlobalConfiguration.QUERY_PARALLEL_SCAN);
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, enabled);
      try {
        body.run();
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, before);
      }
    }

    /** The strategy the fetch picks is decided on the first pull and shown by the executed plan. */
    private void assertServedBy(final String tail, final Served served) {
      try (final ResultSet rs = database.query("sql", "PROFILE " + SELECT + tail)) {
        while (rs.hasNext())
          rs.next();
        final String plan = rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
        assertThat(plan).as(tail).contains("EXTRACT VALUE FROM INDEX ENTRY");
        switch (served) {
        case INDEX_ORDER -> assertThat(plan).as(tail).doesNotContain("served by");
        case PHYSICAL_ORDER -> assertThat(plan).as(tail).contains("served by physical order").doesNotContain("loaded in parallel");
        case PARALLEL_PHYSICAL_ORDER -> assertThat(plan).as(tail).contains("served by physical order").contains("loaded in parallel");
        case FULL_SCAN -> assertThat(plan).as(tail).contains("served by full scan");
        }
      }
    }

    private void assertRows(final String tail, final IntPredicate outer, final boolean ordered, final Served served) {
      assertServedBy(tail, served);
      final List<String> actual = rows(SELECT + tail);
      final List<String> expected = new ArrayList<>();
      for (int i = 0; i < RECORDS; i++)
        if (i != 11 && outer.test(i))
          expected.add(i + "->" + (i + 1 == 11 || i + 1 == RECORDS ? "" : "n" + (i + 1)));
      if (tail.contains("DESC"))
        expected.sort((a, b) -> Integer.compare(Integer.parseInt(b.split("->")[0]), Integer.parseInt(a.split("->")[0])));
      if (ordered)
        assertThat(actual).as(tail).containsExactlyElementsOf(expected);
      else
        assertThat(actual).as(tail).containsExactlyInAnyOrderElementsOf(expected);
    }

    private List<String> rows(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.stream().map(r -> r.getProperty("id") + "->" + nameOf(r.getProperty("nxt"))).toList();
      }
    }

    private static String nameOf(final Object nxt) {
      if (!(nxt instanceof List<?> list) || list.isEmpty())
        return "";
      return ((Result) list.getFirst()).getProperty("name");
    }
  }
}
