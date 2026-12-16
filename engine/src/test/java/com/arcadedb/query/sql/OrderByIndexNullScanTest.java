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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #8664: an ascending {@code ORDER BY} over an indexed property scanned the whole type looking for
 * null values before reading the index, even when the schema (NOTNULL) or the WHERE clause guarantees there are none.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class OrderByIndexNullScanTest extends TestHelper {

  private String plan(final String query) {
    try (final ResultSet rs = database.command("sql", "EXPLAIN " + query)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }

  private List<Integer> values(final String query) {
    final List<Integer> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.getProperty("x"));
      }
    }
    return out;
  }

  private void load(final String type, final boolean notNull, final boolean withNulls) {
    database.command("sql", "CREATE DOCUMENT TYPE " + type);
    database.command("sql", "CREATE PROPERTY " + type + ".x INTEGER" + (notNull ? " (notnull true, mandatory true)" : ""));
    database.command("sql", "CREATE INDEX ON " + type + " (x) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 20; i > 0; i--)
        database.newDocument(type).set("x", i).save();
      if (withNulls)
        database.newDocument(type).save();
    });
  }

  @Test
  void notNullPropertySkipsNullScan() {
    load("N", true, false);
    assertThat(plan("SELECT x FROM N ORDER BY x LIMIT 3")).doesNotContain("PARALLEL").doesNotContain("FETCH FROM TYPE");
    assertThat(values("SELECT x FROM N ORDER BY x LIMIT 3")).containsExactly(1, 2, 3);
    assertThat(values("SELECT x FROM N ORDER BY x DESC LIMIT 3")).containsExactly(20, 19, 18);
  }

  @Test
  void whereExcludingNullsSkipsNullScan() {
    load("D", false, true);
    assertThat(plan("SELECT x FROM D WHERE x IS NOT NULL ORDER BY x LIMIT 3")).doesNotContain("FETCH FROM TYPE");
    assertThat(values("SELECT x FROM D WHERE x IS NOT NULL ORDER BY x LIMIT 3")).containsExactly(1, 2, 3);
    assertThat(values("SELECT x FROM D WHERE x > 5 AND x IS NOT NULL ORDER BY x LIMIT 2")).containsExactly(6, 7);
  }

  @Test
  void nullableAscendingStillReturnsNullsFirst() {
    load("D", false, true);
    assertThat(plan("SELECT x FROM D ORDER BY x LIMIT 3")).contains("FETCH FROM TYPE");
    final List<Integer> asc = values("SELECT x FROM D ORDER BY x LIMIT 3");
    assertThat(asc).hasSize(3);
    assertThat(asc.getFirst()).isNull();
    assertThat(values("SELECT x FROM D WHERE x IS NULL OR x < 3 ORDER BY x")).hasSize(3);
  }

  /** A comparison with a null operand is unknown (#8979), so {@code >=} and {@code <=} exclude null rows like {@code >}. */
  @Test
  void selfComparisonWithGreaterOrEqualExcludesTheNullRow() {
    load("D", false, true);
    assertThat(plan("SELECT x FROM D WHERE x >= x ORDER BY x LIMIT 3")).doesNotContain("FETCH FROM TYPE");
    assertThat(values("SELECT x FROM D WHERE x >= x ORDER BY x")).hasSize(20).doesNotContainNull();
  }

  /** Only one OR branch excludes nulls: the other can match a null row, so the null sub-plan must stay. */
  @Test
  void orBranchWithoutNullExclusionKeepsTheNullScan() {
    load("D", false, true);
    assertThat(plan("SELECT x FROM D WHERE x > 18 OR x < 3 ORDER BY x")).doesNotContain("FETCH FROM TYPE");
    assertThat(plan("SELECT x FROM D WHERE x > 18 OR x IS NULL ORDER BY x")).contains("FETCH FROM TYPE");
    assertThat(values("SELECT x FROM D WHERE x > 18 OR x IS NULL ORDER BY x")).hasSize(3);
  }

  /** Issue #8701: NOTNULL without MANDATORY accepts a record that never sets the property, which the index does not hold. */
  @Test
  void notNullWithoutMandatoryKeepsRecordsMissingTheProperty() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.x INTEGER (notnull true)");
    database.command("sql", "CREATE PROPERTY T.id STRING");
    database.command("sql", "CREATE INDEX ON T (x) NOTUNIQUE");
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        database.newDocument("T").set("x", i).set("id", "v" + i).save();
      database.newDocument("T").set("id", "missing").save();
    });

    assertThat(plan("SELECT FROM T ORDER BY x")).contains("FETCH FROM TYPE");
    for (final String q : new String[] { "SELECT FROM T ORDER BY x", "SELECT x, id FROM T ORDER BY x",
        "SELECT FROM T ORDER BY x LIMIT 10" }) {
      final List<String> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", q)) {
        while (rs.hasNext())
          ids.add(rs.next().getProperty("id"));
      }
      assertThat(ids).as(q).containsExactly("missing", "v0", "v1", "v2", "v3");
    }
  }

  /*
   * #11701: an unbounded ORDER BY on an indexed property with a LIMIT is served from the index in both directions whenever
   * the index can place the null keys where the sort puts them: when the property cannot hold a null (MANDATORY NOTNULL),
   * also on a subtype that inherits it, and when the index holds the null keys (NULL_STRATEGY INDEX). SQL sorts null keys
   * first ascending, openCypher last ascending, so the nulls-first direction of an index that skips null keys still needs
   * a scan of the type to find them.
   */
  private void createBothDirectionsData() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Rec");
      database.command("sql", "CREATE PROPERTY Rec.k LONG (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE PROPERTY Rec.s STRING (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE INDEX ON Rec (k) NOTUNIQUE");
      database.command("sql", "CREATE INDEX ON Rec (s) UNIQUE");
      database.command("sql", "CREATE VERTEX TYPE SubRec EXTENDS Rec");
      // openCypher reads a whole label in key order from a single-property index only, SQL also from a composite one
      database.command("sql", "CREATE VERTEX TYPE Comp");
      database.command("sql", "CREATE PROPERTY Comp.k STRING (MANDATORY true, NOTNULL true)");
      database.command("sql", "CREATE PROPERTY Comp.s STRING");
      database.command("sql", "CREATE INDEX ON Comp (k, s) NOTUNIQUE");
      database.command("sql", "CREATE VERTEX TYPE SubComp EXTENDS Comp");
      database.command("sql", "CREATE VERTEX TYPE Opt");
      database.command("sql", "CREATE PROPERTY Opt.k LONG");
      database.command("sql", "CREATE INDEX ON Opt (k) NOTUNIQUE NULL_STRATEGY INDEX");
      database.command("sql", "CREATE VERTEX TYPE SubOpt EXTENDS Opt");
      for (int i = 0; i < 20; i++) {
        // Duplicate k values across the supertype and the subtype, unique s
        database.command("sql", "CREATE VERTEX Rec SET k = ?, s = ?", i % 7, "r" + (100 + i));
        database.command("sql", "CREATE VERTEX SubRec SET k = ?, s = ?", i % 5, "s" + (100 + i));
        database.command("sql", "CREATE VERTEX Comp SET k = ?, s = ?", "c" + i % 3, "x" + i);
        database.command("sql", "CREATE VERTEX SubComp SET k = ?", "c" + i % 8);
        database.command("sql", "CREATE VERTEX Opt SET k = ?", i % 6);
        database.command("sql", "CREATE VERTEX SubOpt SET k = ?", i % 4);
      }
      // Null and missing keys where the property allows them
      database.command("sql", "CREATE VERTEX Opt SET k = null");
      database.command("sql", "CREATE VERTEX Opt");
      database.command("sql", "CREATE VERTEX SubOpt");
    });
  }

  // Regression: #11701
  @Test
  void sqlServesBothDirectionsFromTheIndex() {
    createBothDirectionsData();
    for (final String type : List.of("Rec", "SubRec", "Comp", "SubComp", "Opt", "SubOpt"))
      for (final String direction : List.of("ASC", "DESC")) {
        final String query = "SELECT k FROM " + type + " ORDER BY k " + direction + " SKIP 2 LIMIT 9";
        final ResultSet result = database.query("sql", query);
        final List<Object> keys = keys(result);
        final String plan = result.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
        assertThat(plan).as(query).contains("FETCH FROM INDEX VALUES " + direction).doesNotContain("FETCH FROM BUCKET")
            .doesNotContain("ORDER BY");
        // SQL sorts null keys first ascending, last descending
        assertThat(keys).as(query).isEqualTo(expected(type, "ASC".equals(direction), "ASC".equals(direction), 2, 9));
      }
  }

  // Regression: #11701
  @Test
  void cypherServesBothDirectionsFromTheIndex() {
    createBothDirectionsData();
    for (final String type : List.of("Rec", "SubRec", "Opt", "SubOpt"))
      for (final String direction : List.of("ASC", "DESC")) {
        final String query = "MATCH (r:" + type + ") RETURN r.k AS k ORDER BY r.k " + direction + " SKIP 2 LIMIT 9";
        final List<Object> keys = keys(database.query("opencypher", query));
        final String plan = explain(query);
        assertThat(plan).as(query).contains("NodeIndexRangeScan").doesNotContain("NodeByLabelScan").doesNotContain("OrderByStep");
        // openCypher sorts null keys last ascending, first descending
        assertThat(keys).as(query).isEqualTo(expected(type, "ASC".equals(direction), !"ASC".equals(direction), 2, 9));
      }
  }

  private String explain(final String query) {
    try (final ResultSet result = database.query("opencypher", "EXPLAIN " + query)) {
      final Result row = result.next();
      return row.toJSON().toString();
    }
  }

  /** The keys the slow plan (scan and sort) returns, computed from every record of the type and its subtypes. */
  @SuppressWarnings("unchecked")
  private List<Object> expected(final String type, final boolean ascending, final boolean nullsFirst, final int skip,
      final int limit) {
    final List<Object> all = keys(database.query("sql", "SELECT k FROM " + type));
    final List<Object> nulls = all.stream().filter(k -> k == null).toList();
    final Comparator<Object> natural = (a, b) -> ((Comparable<Object>) a).compareTo(b);
    final Comparator<Object> order = ascending ? natural : natural.reversed();
    final List<Object> values = all.stream().filter(k -> k != null).sorted(order).toList();
    final List<Object> sorted = nullsFirst ?
        Stream.concat(nulls.stream(), values.stream()).toList() :
        Stream.concat(values.stream(), nulls.stream()).toList();
    return sorted.subList(skip, Math.min(sorted.size(), skip + limit));
  }

  private static List<Object> keys(final ResultSet result) {
    final List<Object> keys = new ArrayList<>();
    while (result.hasNext()) {
      final Object k = result.next().getProperty("k");
      keys.add(k instanceof Number n ? (Object) n.longValue() : k);
    }
    return keys;
  }
}
