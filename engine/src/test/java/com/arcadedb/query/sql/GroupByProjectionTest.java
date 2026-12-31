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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a grouped SELECT projects: non-key items, conditions and CASE over an aggregate, and LET keys.
 */
class GroupByProjectionTest {

  /**
   * A GROUP BY on a plain key with no aggregate in the projection answered null for every non-key item, while the same item answered a
   * value of the group as soon as an aggregate was projected beside it. Two refusals of an aggregate the statement cannot compute were
   * raised as a server fault instead of a {@link CommandSemanticException}.
   */
  @Nested
  class NonKeyItems extends TestHelper {
    @BeforeEach
    void createData() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.transaction(() -> database.command("sql", "INSERT INTO T CONTENT [{\"g\":\"a\",\"v\":1},{\"g\":\"b\",\"v\":10}]"));
    }

    // Regression: #14843, #14844
    @Test
    void nonKeyItemWithoutAggregateAnswersTheGroupValue() {
      assertThat(column("SELECT g, v AS x FROM T GROUP BY g ORDER BY g", "x")).containsExactly(1, 10);
      assertThat(column("SELECT g, v.asString() AS x FROM T GROUP BY g ORDER BY g", "x")).containsExactly("1", "10");
      assertThat(column("SELECT g, abs(v) AS x FROM T GROUP BY g ORDER BY g", "x")).containsExactly(1, 10);
    }

    // Regression: #14843, #14844
    @Test
    void computedKeyAndComputedItems() {
      assertThat(column("SELECT g.toUpperCase() AS u, v AS x FROM T GROUP BY g.toUpperCase() ORDER BY u", "x")).containsExactly(1, 10);
      assertThat(column("SELECT v AS x FROM T GROUP BY v + 1 ORDER BY x", "x")).containsExactly(1, 10);
      assertThat(column("SELECT g, v FROM T GROUP BY g ORDER BY v DESC", "v")).containsExactly(10, 1);
    }

    // Regression: #14843, #14844
    @Test
    void plainFieldAliasAsKey() {
      assertThat(column("SELECT g AS k FROM T GROUP BY k ORDER BY k", "k")).containsExactly("a", "b");
      assertThat(column("SELECT g AS k, v AS x FROM T GROUP BY k ORDER BY k DESC", "x")).containsExactly(10, 1);
    }

    // Regression: #14843, #14844
    @Test
    void excludedItemIsNotForwardedAsANullColumn() {
      database.transaction(() -> database.command("sql", "UPDATE T SET secret = 'hidden'"));
      try (final ResultSet rs = database.query("sql", "SELECT g, v AS x, !secret FROM T GROUP BY g ORDER BY g")) {
        int rows = 0;
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("g", "x");
          ++rows;
        }
        assertThat(rows).isEqualTo(2);
      }
      try (final ResultSet rs = database.query("sql", "SELECT g, v AS x, count(*) AS c, !secret FROM T GROUP BY g ORDER BY g")) {
        int rows = 0;
        while (rs.hasNext()) {
          final Result row = rs.next();
          assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("g", "x", "c");
          ++rows;
        }
        assertThat(rows).isEqualTo(2);
      }
    }

    // Regression: #14843, #14844
    /**
     * After the split the final projection holds the forwarded alias as a bare identifier: an ORDER BY on that alias must not be
     * taken for the stored property of the same name and answered by walking an index on it.
     */
    @Test
    void orderByForwardedAliasIsNotAnsweredByAnIndexOnThePropertyOfThatName() {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.command("sql", "CREATE PROPERTY D.g STRING");
      database.command("sql", "CREATE PROPERTY D.x INTEGER");
      database.command("sql", "CREATE INDEX ON D (x) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON D (g) NOTUNIQUE");
      database.transaction(() -> database.command("sql",
          "INSERT INTO D CONTENT [{\"g\":\"a\",\"v\":10,\"x\":1},{\"g\":\"b\",\"v\":1,\"x\":2}]"));

      assertThat(column("SELECT g, v AS x FROM D GROUP BY g ORDER BY x", "g")).containsExactly("b", "a");
      assertThat(column("SELECT g, v AS x FROM D GROUP BY g ORDER BY x LIMIT 1", "g")).containsExactly("b");
      assertThat(column("SELECT g, v AS x, count(*) AS c FROM D GROUP BY g ORDER BY x", "g")).containsExactly("b", "a");
      assertThat(column("SELECT g, 0 - v AS x FROM D GROUP BY g ORDER BY x DESC", "g")).containsExactly("b", "a");

      // an alias of a stored property still sorts on that property, through the index or not
      assertThat(column("SELECT g AS k FROM D GROUP BY k ORDER BY k", "k")).containsExactly("a", "b");
      assertThat(column("SELECT g AS k, v AS y FROM D GROUP BY k ORDER BY k DESC", "y")).containsExactly(1, 10);
    }

    // Regression: #14843, #14844
    @Test
    void sameValueWithAndWithoutAggregate() {
      assertThat(column("SELECT g, v AS x FROM T GROUP BY g ORDER BY g", "x"))
          .isEqualTo(column("SELECT g, v AS x, count(*) AS c FROM T GROUP BY g ORDER BY g", "x"));
    }

    // Regression: #14843, #14844
    @Test
    void groupByAliasOfComputedItemWithoutAggregate() {
      assertThat(column("SELECT g.toUpperCase() AS k FROM T GROUP BY k ORDER BY k", "k")).containsExactly("A", "B");
      assertThat(column("SELECT g.toUpperCase() AS k, v AS x FROM T GROUP BY k ORDER BY k", "x")).containsExactly(1, 10);
    }

    // Regression: #14843, #14844
    @Test
    void keyOnlyProjectionsStillGroup() {
      assertThat(column("SELECT g FROM T GROUP BY g ORDER BY g", "g")).containsExactly("a", "b");
      assertThat(column("SELECT g AS k FROM T GROUP BY g ORDER BY k", "k")).containsExactly("a", "b");
    }

    // Regression: #14843, #14844
    @Test
    void mixingAggregateAndRecordValueIsAClientError() {
      assertThatThrownBy(() -> column("SELECT g, sum(v) + v AS x FROM T GROUP BY g", "x"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot mix aggregate");
      assertThatThrownBy(() -> column("SELECT g, [sum(v), v] AS x FROM T GROUP BY g", "x"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot mix aggregate");
    }

    // Regression: #14843, #14844
    @Test
    void groupByAggregateIsAClientError() {
      assertThatThrownBy(() -> column("SELECT g, count(*) AS c FROM T GROUP BY sum(v)", "c"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot group by an aggregate function");
      assertThatThrownBy(() -> column("SELECT g FROM T GROUP BY sum(v)", "g"))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot group by an aggregate function");
    }

    private List<Object> column(final String query, final String name) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(name));
        }
      }
      return values;
    }
  }

  /**
   * An UNWIND of a property that is neither projected nor a GROUP BY key read null when there is no aggregate, so each group answered one
   * row. The property is a value of a record of the group, as it is when it is projected or when there is an aggregate.
   */
  @Nested
  class UnwindOfANonKeyWithoutAggregate extends TestHelper {
    @BeforeEach
    void createData() {
      // one bucket: the groups, and the record of a group that is read first, follow the insertion order
      for (final String type : List.of("P", "M"))
        database.command("sql", "CREATE DOCUMENT TYPE " + type + " BUCKETS 1");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"tags\":[\"a\",\"b\"]},{\"k\":2,\"tags\":[\"c\"]}]");
        database.command("sql", "INSERT INTO M CONTENT [{\"k\":1,\"tags\":[\"a\",\"b\"]},{\"k\":2,\"tags\":[\"c\"]},"
            + "{\"k\":1,\"tags\":[\"d\",\"e\",\"f\"]},{\"k\":2,\"tags\":[\"g\"]}]");
      });
    }

    // Regression: #15992
    @Test
    void groupOfSeveralRecordsUnwindsTheValueOfOneRecord() {
      assertThat(rows("SELECT k FROM M GROUP BY k UNWIND tags AS t", "t")).containsExactly("1:a", "1:b", "2:c");
      assertThat(rows("SELECT k, k AS z FROM M GROUP BY k UNWIND [z, tags[0]] AS t", "t"))
          .containsExactly("1:1", "1:a", "2:2", "2:c");
    }

    // Regression: #15992
    @Test
    void noGeneratedColumnIsReturned() {
      assertThat(columns("SELECT k FROM M GROUP BY k UNWIND tags AS t")).containsExactlyInAnyOrder("k", "t");
      assertThat(columns("SELECT k, k AS z FROM M GROUP BY k UNWIND [z, tags[0]] AS t")).containsExactlyInAnyOrder("k", "z", "t");
      assertThat(columns("SELECT k FROM M GROUP BY k UNWIND tags")).containsExactly("k");
    }

    // Regression: #15992
    @Test
    void recordAttributeOperand() {
      final List<String> firstOfEachGroup = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT k, @rid AS r FROM M LIMIT 2")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          firstOfEachGroup.add(row.getProperty("k") + ":" + row.getProperty("r"));
        }
      }
      assertThat(firstOfEachGroup).hasSize(2).noneMatch(r -> r.endsWith(":null"));
      assertThat(rows("SELECT k FROM M GROUP BY k UNWIND @rid AS t", "t")).isEqualTo(firstOfEachGroup);
    }

    // Regression: #15992
    @Test
    void perRecordLetOperand() {
      assertThat(rows("SELECT k FROM M LET $x = tags GROUP BY k UNWIND $x AS t", "t")).containsExactly("1:a", "1:b", "2:c");
    }

    // Regression: #15992
    @Test
    void aliasedOperand() {
      assertThat(rows("SELECT k FROM P GROUP BY k UNWIND tags AS t", "t")).containsExactly("1:a", "1:b", "2:c");
      assertThat(rows("SELECT k FROM P GROUP BY k UNWIND tags AS t LIMIT 2", "t")).containsExactly("1:a", "1:b");
      assertThat(rows("SELECT k FROM P GROUP BY k UNWIND [k, tags.size()] AS t", "t")).containsExactly("1:1", "1:2", "2:2", "2:1");
    }

    // Regression: #15992
    @Test
    void bareField() {
      assertThat(rows("SELECT k FROM P GROUP BY k UNWIND tags", "k")).containsExactly("1:1", "1:1", "2:2");
    }

    // Regression: #15992
    @Test
    void operandThatReadsAProjectionAliasAndANonKey() {
      assertThat(rows("SELECT k, k AS z FROM P GROUP BY k UNWIND [z, tags[0]] AS t", "t"))
          .containsExactly("1:1", "1:a", "2:2", "2:c");
      assertThat(rows("SELECT k FROM P GROUP BY k UNWIND tags AS t, [t, k] AS u", "u"))
          .containsExactly("1:a", "1:1", "1:b", "1:1", "2:c", "2:2");
    }

    // Regression: #15992
    @Test
    void sameRowsAsWithAnAggregate() {
      for (final String clause : List.of("GROUP BY k UNWIND tags AS t", "GROUP BY k, tags UNWIND tags AS t", "GROUP BY k UNWIND k AS t",
          "GROUP BY k ORDER BY k DESC UNWIND tags AS t"))
        assertThat(rows("SELECT k FROM P " + clause, "t")).as(clause)
            .isEqualTo(rows("SELECT k, count(*) AS c FROM P " + clause, "t"));
    }

    private Set<String> columns(final String sql) {
      try (final ResultSet rs = database.query("sql", sql)) {
        return rs.next().getPropertyNames();
      }
    }

    private List<String> rows(final String sql, final String name) {
      final List<String> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty("k") + ":" + row.getProperty(name));
        }
      }
      return values;
    }
  }

  /**
   * An aggregate inside a parenthesised condition ({@code (count(*) = 3)}, {@code IS NULL}, {@code IN}, {@code CONTAINS},
   * {@code BETWEEN}, {@code AND}/{@code OR}/{@code NOT}) or inside a {@code CASE} was not aggregated: the condition was evaluated per
   * record and the CASE answered null. Each query must answer what the same expression answers over the aggregate computed first in a
   * subquery.
   */
  @Nested
  class AggregatesInConditions extends TestHelper {
    @Override
    protected void beginTest() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE DOCUMENT TYPE Empty");
      database.transaction(() -> database.command("sql",
          "INSERT INTO T CONTENT [{\"g\":\"a\",\"v\":3},{\"g\":\"a\",\"v\":4},{\"g\":\"b\",\"v\":10},{\"g\":\"c\",\"v\":null}]"));
    }

    // Regression: #14846
    @Test
    void aConditionOverAnAggregateIsEvaluatedPerGroup() {
      assertThat(column("SELECT g, (sum(v) > 5) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, null);
      assertThat(column("SELECT g, (count(*) = 2) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
      assertThat(column("SELECT g, (sum(v) IS NULL) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(false, false, true);
      assertThat(column("SELECT g, (sum(v) IS NOT NULL) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, false);
      assertThat(column("SELECT g, (4 IN list(v)) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, null);
      assertThat(column("SELECT g, (sum(v) IN [7, 10]) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, null);
      assertThat(column("SELECT g, (list(v) CONTAINS 4) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
      assertThat(column("SELECT g, (sum(v) BETWEEN 6 AND 8) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, null);
      assertThat(column("SELECT g, (sum(v) > 5 AND count(*) = 2) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
      assertThat(column("SELECT g, (sum(v) > 8 OR count(*) = 2) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, null);
      assertThat(column("SELECT g, (NOT (count(*) = 2)) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(false, true, true);
      assertThat(column("SELECT g, if((count(*) = 2), 'y', 'n') AS r FROM T GROUP BY g ORDER BY g")).containsExactly("y", "n", "n");
      // a group key beside the aggregate reads the projected key
      assertThat(column("SELECT g, (count(*) = 2 AND g = 'a') AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
    }

    // Regression: #14846
    @Test
    void aCaseOverAnAggregateIsEvaluatedPerGroup() {
      assertThat(column("SELECT g, CASE WHEN sum(v) > 5 THEN 'big' ELSE 'small' END AS r FROM T GROUP BY g ORDER BY g"))
          .containsExactly("big", "big", "small");
      assertThat(column("SELECT g, CASE count(*) WHEN 2 THEN 'two' ELSE 'other' END AS r FROM T GROUP BY g ORDER BY g"))
          .containsExactly("two", "other", "other");
      assertThat(column("SELECT g, CASE WHEN true THEN sum(v) END AS r FROM T GROUP BY g ORDER BY g")).containsExactly(7, 10, null);
      assertThat(column("SELECT g, CASE WHEN false THEN 0 ELSE max(v) END AS r FROM T GROUP BY g ORDER BY g")).containsExactly(4, 10, null);
      assertThat(column("SELECT g, CASE WHEN count(*) = 2 THEN 1 ELSE 0 END + 1 AS r FROM T GROUP BY g ORDER BY g"))
          .containsExactly(2, 1, 1);
      assertThat(column("SELECT g, if((count(*) = 2), 1, 0) + 1 AS r FROM T GROUP BY g ORDER BY g")).containsExactly(2, 1, 1);
    }

    // Regression: #14846
    @Test
    void anAggregateInsideTheArgumentOfAnAggregateIsStillConditionalAggregation() {
      assertThat(column("SELECT g, sum(CASE WHEN v > 3 THEN 1 ELSE 0 END) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(1, 1, 0);
      assertThat(column("SELECT g, sum(if((v > 3), 1, 0)) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(1, 1, null);
    }

    // Regression: #14846
    @Test
    void withoutGroupByTheConditionMakesOneRow() {
      assertThat(column("SELECT (count(*) = 4) AS r FROM T")).containsExactly(true);
      assertThat(column("SELECT count(*) AS c, (count(*) = 4) AS r FROM T")).containsExactly(true);
      assertThat(column("SELECT CASE WHEN count(*) = 4 THEN 'y' ELSE 'n' END AS r FROM T")).containsExactly("y");
      assertThat(column("SELECT CASE count(*) WHEN 4 THEN 'y' ELSE 'n' END AS r FROM T")).containsExactly("y");
      assertThat(column("SELECT (count(*) = 0) AS r FROM Empty")).containsExactly(true);
      // a function call or a CASE over count(*) is not the bare count(*) the type's record count answers
      assertThat(column("SELECT if(true, count(*) + 100, 0) AS r FROM T")).containsExactly(104);
      assertThat(column("SELECT [count(*), 1].size() AS r FROM T")).containsExactly(2);
      // while the bare count(*) still takes it
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS r FROM T")) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("CALCULATE USERTYPE SIZE");
        assertThat(rs.next().<Long>getProperty("r")).isEqualTo(4L);
      }
    }

    // Regression: #14846
    @Test
    void anOrderByOnAConditionOverAnAggregateSortsTheGroups() {
      assertThat(column("SELECT g AS r, sum(v) AS s FROM T GROUP BY g ORDER BY (count(*) = 2) DESC, g DESC"))
          .containsExactly("a", "c", "b");
    }

    // Regression: #14846
    @Test
    void matchReturnAggregatesTheConditionAndTheCase() {
      assertThat(column("MATCH {type: T, as: t} RETURN (count(*) = 4) AS r")).containsExactly(true);
      assertThat(column("MATCH {type: T, as: t} RETURN count(*) AS c, CASE WHEN count(*) = 4 THEN 'y' ELSE 'n' END AS r"))
          .containsExactly("y");
    }

    /** Runs the query twice, so a split that changed the parsed statement shows up on the cached plan of the second run. */
    private List<Object> column(final String sql) {
      final List<Object> first = runColumn(sql);
      assertThat(runColumn(sql)).as(sql).isEqualTo(first);
      return first;
    }

    private List<Object> runColumn(final String sql) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Object value = row.getProperty("r");
          values.add(value instanceof Number n && !(value instanceof Double) ? n.intValue() : value);
        }
      }
      return values;
    }
  }

  /**
   * An ORDER BY on a LET variable or a property that is neither projected nor a GROUP BY property was evaluated on the aggregated row when
   * there is no aggregate. That row does not hold it, so the sort key was the same for every group: the rows came back unsorted, and a
   * LIMIT returned the wrong ones.
   */
  @Nested
  class OrderByUnprojectedKeyWithoutAggregate extends TestHelper {
    @BeforeEach
    void createData() {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.transaction(() -> database.command("sql",
          "INSERT INTO P CONTENT [{\"k\":1,\"g\":\"a\",\"n\":30},{\"k\":2,\"g\":\"b\",\"n\":10},{\"k\":3,\"g\":\"c\",\"n\":20}]"));
    }

    // Regression: #15988
    @Test
    void letKey() {
      assertThat(k("SELECT k FROM P LET $x = g GROUP BY k, $x ORDER BY $x DESC")).containsExactly(3, 2, 1);
      assertThat(k("SELECT k FROM P LET $x = n GROUP BY k, $x ORDER BY $x")).containsExactly(2, 3, 1);
    }

    // Regression: #15988
    @Test
    void letKeyWithSkipAndLimit() {
      assertThat(k("SELECT k FROM P LET $x = g GROUP BY k, $x ORDER BY $x DESC LIMIT 1")).containsExactly(3);
      assertThat(k("SELECT k FROM P LET $x = g GROUP BY k, $x ORDER BY $x DESC SKIP 1")).containsExactly(2, 1);
      assertThat(k("SELECT k FROM P LET $x = g GROUP BY k, $x ORDER BY $x DESC SKIP 1 LIMIT 1")).containsExactly(2);
    }

    // Regression: #15988
    @Test
    void propertyThatIsNotAKey() {
      assertThat(k("SELECT k FROM P GROUP BY k ORDER BY n")).containsExactly(2, 3, 1);
      assertThat(k("SELECT k FROM P GROUP BY k ORDER BY n DESC LIMIT 1")).containsExactly(1);
      assertThat(k("SELECT k FROM P GROUP BY k ORDER BY 0 - n")).containsExactly(1, 3, 2);
    }

    // Regression: #15988
    @Test
    void sameOrderAsWithAnAggregate() {
      for (final String orderBy : List.of("LET $x = n GROUP BY k, $x ORDER BY $x", "GROUP BY k ORDER BY n DESC",
          "GROUP BY k, g ORDER BY g DESC", "GROUP BY k, g ORDER BY g.toUpperCase() DESC", "GROUP BY k, 0 - n ORDER BY 0 - n"))
        assertThat(k("SELECT k FROM P " + orderBy)).as(orderBy).isEqualTo(k("SELECT k, count(*) AS c FROM P " + orderBy));
    }

    // Regression: #15988
    @Test
    void theSortKeyOfAGroupIsThatOfItsFirstRecord() {
      // ONE BUCKET, SO THE RECORDS ARE READ IN INSERT ORDER. THE LAST, THE SMALLEST OR THE LARGEST VALUE OF EACH GROUP WOULD ANSWER [1, 2]
      database.command("sql", "CREATE DOCUMENT TYPE Q BUCKETS 1");
      database.transaction(() -> database.command("sql",
          "INSERT INTO Q CONTENT [{\"k\":1,\"n\":30},{\"k\":2,\"n\":10},{\"k\":1,\"n\":5},{\"k\":2,\"n\":40}]"));

      assertThat(k("SELECT k FROM Q GROUP BY k ORDER BY n")).containsExactly(2, 1);
    }

    // Regression: #15988
    @Test
    void theSortKeyIsNotReturned() {
      try (final ResultSet rs = database.query("sql", "SELECT k FROM P LET $x = g GROUP BY k, $x ORDER BY $x DESC")) {
        while (rs.hasNext())
          assertThat(rs.next().getPropertyNames()).containsExactly("k");
      }
    }

    // Regression: #15988
    @Test
    void anIndexOnTheSortKeyStillGivesTheOrder() {
      database.command("sql", "CREATE PROPERTY P.n INTEGER");
      database.command("sql", "CREATE INDEX ON P (n) NOTUNIQUE");

      for (final String sql : List.of("SELECT k FROM P GROUP BY k ORDER BY n", "SELECT k FROM P GROUP BY k, n ORDER BY n",
          "SELECT k FROM P WHERE n > 0 GROUP BY k ORDER BY n")) {
        assertThat(k(sql)).as(sql).containsExactly(2, 3, 1);
        try (final ResultSet rs = database.command("sql", "EXPLAIN " + sql)) {
          assertThat(rs.next().<String>getProperty("executionPlanAsString")).as(sql).contains("FETCH FROM INDEX")
              .doesNotContain("ORDER BY");
        }
      }
    }

    private List<Object> k(final String sql) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("k"));
      }
      return values;
    }
  }

  /**
   * A GROUP BY on a per-record LET variable grouped right, but the projected key answered the LET value of the last record read for
   * every group, because the projection evaluated after the aggregation resolved {@code $x} from the context variable before the column
   * of the aggregated row.
   */
  @Nested
  class LetKeys extends TestHelper {
    @BeforeEach
    void createData() {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.transaction(
          () -> database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"g\":\"a\"},{\"k\":2,\"g\":\"a\"},{\"k\":3,\"g\":\"b\"}]"));
    }

    // Regression: #14875
    @Test
    void letKeyAlone() {
      assertThat(column("SELECT $x FROM P LET $x = g GROUP BY $x", "$x")).containsExactlyInAnyOrder("a", "b");
    }

    // Regression: #14875
    @Test
    void letKeyWithAggregate() {
      final Map<Object, Object> counts = new HashMap<>();
      try (final ResultSet rs = database.query("sql", "SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          counts.put(row.getProperty("$x"), row.getProperty("c"));
        }
      }
      assertThat(counts).containsExactlyInAnyOrderEntriesOf(Map.of("a", 2L, "b", 1L));
    }

    // Regression: #14875
    @Test
    void letKeyOfFunctionIsPerRecord() {
      assertThat(column("SELECT $m FROM P LET $m = max(k) GROUP BY $m", "$m")).containsExactlyInAnyOrder(1, 2, 3);
    }

    // Regression: #14875
    @Test
    void orderByLetKey() {
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY $x DESC", "$x")).containsExactly("b", "a");
      assertThat(column("SELECT $x FROM P LET $x = g GROUP BY $x ORDER BY $x", "$x")).containsExactly("a", "b");
    }

    // Regression: #14875
    @Test
    void aliasedLetKeyStillGroups() {
      assertThat(column("SELECT $x AS key, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY key", "key")).containsExactly("a", "b");
    }

    // Regression: #15990
    @Test
    void letKeyKeepsItsValueUnderAnOrderByThatIsNotProjected() {
      // THE COUNT KEEPS THE SORT ITSELF OUT OF THE TEST
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY k", "$x")).containsExactly("a", "b");
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY k DESC", "$x")).containsExactly("b", "a");
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY k DESC LIMIT 1", "$x")).containsExactly("b");
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY $x DESC, k", "$x")).containsExactly("b", "a");
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY max(k) DESC", "$x")).containsExactly("b", "a");
      assertThat(column("SELECT $x FROM P LET $x = g GROUP BY $x ORDER BY k", "$x")).containsExactlyInAnyOrder("a", "b");
    }

    // Regression: #15990
    @Test
    void letKeyKeepsItsValueThroughAnUnwind() {
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x UNWIND [1, 2] AS u", "$x"))
          .containsExactly("a", "a", "b", "b");
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x UNWIND k", "$x")).containsExactly("a", "b");
      assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY k DESC UNWIND [1, 2] AS u", "$x"))
          .containsExactly("b", "b", "a", "a");
    }

    // Regression: #15990
    @Test
    void dollarColumnIsEvaluatedOncePerGroup() {
      database.command("sql", "CREATE DOCUMENT TYPE M");
      database.transaction(() -> {
        for (int i = 0; i < 100; i++)
          database.command("sql", "INSERT INTO M SET k = ?", i);
      });
      // A SECOND EVALUATION DRAWS OTHER NUMBERS, SO THE ROWS WOULD SORT ON ONE VALUE AND RETURN ANOTHER
      for (final String clause : List.of("ORDER BY $x, k", "ORDER BY $x, k UNWIND [1] AS u"))
        assertThat(column("SELECT count(*) + randomInt(1000000) AS $x FROM M GROUP BY k " + clause, "$x").stream()
            .map(v -> ((Number) v).longValue()).toList()).as(clause).hasSize(100).isSorted();
    }

    // Regression: #15990
    @Test
    void letKeyThatIsUnwoundKeepsTheValueOfItsGroup() {
      database.command("sql", "CREATE DOCUMENT TYPE U");
      database.transaction(() -> {
        for (int i = 1; i <= 3; i++)
          database.command("sql", "INSERT INTO U SET k = ?", i);
      });
      assertThat(column("SELECT $x, count(*) AS c FROM U LET $x = [k, k] GROUP BY $x ORDER BY k UNWIND $x", "$x"))
          .containsExactly(1, 1, 2, 2, 3, 3);
    }

    // Regression: #15990
    @Test
    void dollarColumnNamedAsALetVariableKeepsItsOwnValue() {
      for (final String clause : List.of("ORDER BY k", "UNWIND [1] AS u", "ORDER BY k UNWIND [1] AS u"))
        assertThat(column("SELECT count(*) + 100 AS $x FROM P LET $x = g GROUP BY g " + clause, "$x")).as(clause)
            .containsExactlyInAnyOrder(102L, 101L);
    }

    // Regression: #15990
    @Test
    void letKeyThatIsUnwoundWithoutBeingProjectedKeepsTheValueOfItsGroup() {
      database.command("sql", "CREATE DOCUMENT TYPE L");
      database.transaction(() -> database.command("sql", "INSERT INTO L CONTENT [{\"l\":[1,2]},{\"l\":[1,2]},{\"l\":[3]}]"));
      // THE LIST OF THE LAST RECORD HAS ONE ELEMENT: UNWINDING IT FOR EVERY GROUP RETURNS ONE ROW OF THE FIRST GROUP INSTEAD OF TWO
      for (final String clause : List.of("UNWIND $x", "ORDER BY c UNWIND $x"))
        assertThat(column("SELECT count(*) AS c FROM L LET $x = l GROUP BY $x " + clause, "c")).as(clause)
            .containsExactlyInAnyOrder(2L, 2L, 1L);
    }

    // Regression: #15990
    @Test
    void dollarColumnNamedAsALetVariableKeepsItsOwnValueWithoutAGroupBy() {
      assertThat(column("SELECT k AS $x FROM P LET $x = g ORDER BY g DESC, k", "$x")).containsExactly(3, 1, 2);
      assertThat(column("SELECT k AS $x FROM P LET $x = g UNWIND [1] AS u", "$x")).containsExactlyInAnyOrder(1, 2, 3);
      assertThat(column("SELECT $x FROM P LET $x = [k, k] ORDER BY g DESC, k UNWIND $x", "$x")).containsExactly(3, 3, 1, 1, 2, 2);
    }

    // Regression: #15990
    @Test
    void unwindAliasNamedAsALetVariableKeepsTheUnwoundValue() {
      assertThat(column("SELECT k FROM P LET $x = g ORDER BY g DESC, k UNWIND [7, 8] AS $x", "$x")).containsExactly(7, 8, 7, 8, 7, 8);
      assertThat(column("SELECT k, count(*) AS c FROM P LET $x = g GROUP BY k UNWIND [7, 8] AS $x", "$x"))
          .containsExactlyInAnyOrder(7, 8, 7, 8, 7, 8);
    }

    @Test
    void theCarriedLetKeyIsNotReturned() {
      for (final String clause : List.of("ORDER BY k", "UNWIND k", "ORDER BY k UNWIND [1] AS c"))
        try (final ResultSet rs = database.query("sql", "SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x " + clause)) {
          while (rs.hasNext())
            assertThat(rs.next().getPropertyNames()).as(clause).containsExactlyInAnyOrder("$x", "c");
        }
    }

    // Regression: #14875
    @Test
    void twoLetKeysKeepTheirOwnValues() {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT $x, $y, count(*) AS c FROM P LET $x = g, $y = k % 2 GROUP BY $x, $y ORDER BY $x, $y")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("$x") + "/" + row.getProperty("$y") + "=" + row.getProperty("c"));
        }
      }
      assertThat(rows).containsExactly("a/0=1", "a/1=1", "b/1=1");
    }

    // Regression: #14875
    @Test
    void letKeyMixedWithAPropertyKey() {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT $x, k, count(*) AS c FROM P LET $x = g GROUP BY $x, k ORDER BY k")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("$x") + "/" + row.getProperty("k") + "=" + row.getProperty("c"));
        }
      }
      assertThat(rows).containsExactly("a/1=1", "a/2=1", "b/3=1");
    }

    // Regression: #14875
    @Test
    void propertyAliasedAsDollarName() {
      assertThat(column("SELECT g AS $y, count(*) AS c FROM P GROUP BY g ORDER BY $y", "$y")).containsExactly("a", "b");
    }

    // Regression: #14875
    @Test
    void groupByTheDollarAliasOfAProperty() {
      // GROUP BY $y NAMES THE PROJECTION ALIAS, NOT A CONTEXT VARIABLE: IT MUST GROUP ON THE CARRIED COLUMN, NOT ON AN UNSET $y
      final Map<Object, Object> counts = new HashMap<>();
      try (final ResultSet rs = database.query("sql", "SELECT g AS $y, count(*) AS c FROM P GROUP BY $y")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          counts.put(row.getProperty("$y"), row.getProperty("c"));
        }
      }
      assertThat(counts).containsExactlyInAnyOrderEntriesOf(Map.of("a", 2L, "b", 1L));
    }

    // Regression: #14875
    @Test
    void projectionAliasTakesPrecedenceOverTheCarriedExpression() {
      // GROUP BY g NAMES THE PROJECTION "k AS g", NOT THE SOURCE PROPERTY g CARRIED FOR $y
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT k AS g, g AS $y, count(*) AS c FROM P GROUP BY g ORDER BY g")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("g") + "/" + row.getProperty("$y") + "=" + row.getProperty("c"));
        }
      }
      assertThat(rows).containsExactly("1/a=1", "2/a=1", "3/b=1");
    }

    // Regression: #14875
    @Test
    void groupByReusesTheCarriedLetKey() {
      // THE GROUP BY KEY IS THE CARRIED COLUMN: $x IS NOT EVALUATED A SECOND TIME PER RECORD UNDER A GROUP BY ALIAS OF ITS OWN
      try (final ResultSet rs = database.command("sql", "EXPLAIN SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x")) {
        final String plan = rs.next().getProperty("executionPlanAsString");
        assertThat(plan).contains("LET_KEY").doesNotContain("GROUP_BY_ALIAS");
      }
    }

    // Regression: #15986
    @Test
    void renamedLetKeyWithoutAggregate() {
      assertThat(column("SELECT $x AS s FROM P LET $x = g GROUP BY $x", "s")).containsExactlyInAnyOrder("a", "b");
    }

    @Test
    void renamedLetKeyBesideAPropertyKeyWithoutAggregate() {
      assertThat(rows("SELECT k, $x AS s FROM P LET $x = g GROUP BY k, $x", "k", "s")).containsExactlyInAnyOrder("1/a", "2/a", "3/b");
      assertThat(rows("SELECT $x AS s, k FROM P LET $x = g GROUP BY $x, k", "s", "k")).containsExactlyInAnyOrder("a/1", "a/2", "b/3");
    }

    @Test
    void twoRenamedLetKeysWithoutAggregate() {
      assertThat(rows("SELECT $x AS s, $y AS t FROM P LET $x = g, $y = k % 2 GROUP BY $x, $y", "s", "t"))
          .containsExactlyInAnyOrder("a/1", "a/0", "b/1");
    }

    @Test
    void renamedLetSubQueryKeyWithoutAggregate() {
      database.command("sql", "CREATE DOCUMENT TYPE Q");
      database.transaction(() -> database.command("sql", "INSERT INTO Q CONTENT [{\"g\":\"a\",\"n\":10},{\"g\":\"b\",\"n\":20}]"));

      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT $x AS s FROM P LET $x = (SELECT n FROM Q WHERE g = $parent.$current.g) GROUP BY $x")) {
        while (rs.hasNext()) {
          final List<Result> subQueryRows = rs.next().getProperty("s");
          assertThat(subQueryRows).hasSize(1);
          values.add(subQueryRows.getFirst().getProperty("n"));
        }
      }
      assertThat(values).containsExactlyInAnyOrder(10, 20);
    }

    @Test
    void orderByTheNewNameOfALetKeyWithoutAggregate() {
      assertThat(column("SELECT $x AS s FROM P LET $x = g GROUP BY $x ORDER BY s", "s")).containsExactly("a", "b");
      assertThat(column("SELECT $x AS s FROM P LET $x = g GROUP BY $x ORDER BY s DESC", "s")).containsExactly("b", "a");
      assertThat(column("SELECT $x AS s FROM P LET $x = g GROUP BY $x ORDER BY s LIMIT 1", "s")).containsExactly("a");
    }

    private List<String> rows(final String sql, final String first, final String second) {
      final List<String> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(first) + "/" + row.getProperty(second));
        }
      }
      return values;
    }

    private List<Object> column(final String sql, final String name) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", sql)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(name));
      }
      return values;
    }
  }
}
