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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the queries answered through an index on a collection property (BY KEY, BY VALUE, BY ITEM, or the
 * whole value): the index never changes the answer a scan gives, for a compound index with several collection modifiers, a
 * prefix scan over a composite index whose trailing collection column is unbound, and a lookup key that is not a collection.
 */
class CollectionIndexQueryTest extends TestHelper {
  /*
   * Issue #12444: a compound index with more than one collection modifier ({@code m1 BY KEY, m2 BY VALUE}) expanded only the
   * last modified property and stored the others as whole values, so the indexed path answered nothing where a scan answered
   * the record. Every BY KEY / BY VALUE property, and a group of BY ITEM properties of one list, is now expanded, and the
   * entries are their cross product: the predicates the planner answers with such an index are independent membership tests.
   */
  private static final String BOTH_MAPS = "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'wanted'";

  // Regression: #12444
  @Test
  void reporterScenarioIndexAgreesWithScan() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE FreshMapScan");
      database.command("sql", "CREATE DOCUMENT TYPE FreshMapIndexed");
      // the report leaves out the declarations and the index type, which CREATE INDEX requires
      database.command("sql", "CREATE PROPERTY FreshMapIndexed.m1 MAP");
      database.command("sql", "CREATE PROPERTY FreshMapIndexed.m2 MAP");
      database.command("sql", "CREATE INDEX fresh_idx_map_multi ON FreshMapIndexed (m1 BY KEY, m2 BY VALUE) NOTUNIQUE");
      database.command("sql", "INSERT INTO FreshMapScan SET m1 = {'k1':'v1'}, m2 = {'k2':'wanted'}");
      database.command("sql", "INSERT INTO FreshMapIndexed SET m1 = {'k1':'v1'}, m2 = {'k2':'wanted'}");
    });

    assertThat(count("FreshMapScan", BOTH_MAPS)).isEqualTo(1L);
    assertThat(explain("FreshMapIndexed", BOTH_MAPS)).contains("FETCH FROM INDEX fresh_idx_map_multi");
    assertThat(count("FreshMapIndexed", BOTH_MAPS)).isEqualTo(1L);
    // the first column holds the keys of m1, not m1 as a whole
    assertThat(count("FreshMapIndexed", "m1 CONTAINSKEY 'v1' AND m2 CONTAINSVALUE 'wanted'")).isEqualTo(0L);
    // the report's supplementary query compares the whole map, which the scan answers: the index must not change it
    final String wholeMap = "m1 = {'k1':'v1'} AND m2 CONTAINSVALUE 'wanted'";
    assertThat(count("FreshMapScan", wholeMap)).isEqualTo(1L);
    assertThat(count("FreshMapIndexed", wholeMap)).isEqualTo(1L);
  }

  // Regression: #12444
  @Test
  void everyKeyOfOneMapPairsWithEveryValueOfTheOther() {
    createTypeWithIndex("Doc", "m1 MAP", "m2 MAP", "(m1 BY KEY, m2 BY VALUE)");
    database.transaction(() -> database.command("sql",
        "INSERT INTO Doc SET name = 'a', m1 = {'k1':'x','k2':'y'}, m2 = {'p':'v1','q':'v2','r':'v1'}"));

    for (final String key : new String[] { "k1", "k2" })
      for (final String value : new String[] { "v1", "v2" })
        assertThat(count("Doc", "m1 CONTAINSKEY '" + key + "' AND m2 CONTAINSVALUE '" + value + "'")).as(key + "/" + value)
            .isEqualTo(1L);
    assertThat(count("Doc", "m1 CONTAINSKEY 'x' AND m2 CONTAINSVALUE 'v1'")).isEqualTo(0L);
    assertThat(count("Doc", "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'p'")).isEqualTo(0L);

    // 2 keys x 2 distinct values, the duplicate value 'v1' collapsed
    assertThat(database.getSchema().getIndexByName("Doc[m1bykey,m2byvalue]").countEntries()).isEqualTo(4L);
  }

  // Regression: #12444
  @Test
  void keysAndValuesOfTheSameMap() {
    createTypeWithIndex("Same", "m MAP", null, "(m BY KEY, m BY VALUE)");
    database.transaction(() -> database.command("sql", "INSERT INTO Same SET name = 'a', m = {'a':'x','b':'y'}"));

    // an independent membership test on each side: 'a' is a key and 'y' is a value, although not of the same entry
    assertThat(explain("Same", "m CONTAINSKEY 'a' AND m CONTAINSVALUE 'y'")).contains("FETCH FROM INDEX");
    assertThat(count("Same", "m CONTAINSKEY 'a' AND m CONTAINSVALUE 'y'")).isEqualTo(1L);
    assertThat(count("Same", "m CONTAINSKEY 'a' AND m CONTAINSVALUE 'x'")).isEqualTo(1L);
    assertThat(count("Same", "m CONTAINSKEY 'x' AND m CONTAINSVALUE 'a'")).isEqualTo(0L);
  }

  // Regression: #12444
  @Test
  void listItemAndMapKeyInOneIndex() {
    createTypeWithIndex("Mixed", "tags LIST", "m MAP", "(tags BY ITEM, m BY KEY)");
    database.transaction(() -> database.command("sql", "INSERT INTO Mixed SET name = 'a', tags = ['t1','t2'], m = {'k1':1,'k2':2}"));

    assertThat(count("Mixed", "tags CONTAINS 't2' AND m CONTAINSKEY 'k1'")).isEqualTo(1L);
    assertThat(count("Mixed", "tags CONTAINS 't1' AND m CONTAINSKEY 'k2'")).isEqualTo(1L);
    assertThat(count("Mixed", "tags CONTAINS 't3' AND m CONTAINSKEY 'k1'")).isEqualTo(0L);
    assertThat(database.getSchema().getIndexByName("Mixed[tagsbyitem,mbykey]").countEntries()).isEqualTo(4L);
  }

  // Regression: #12444
  @Test
  void mapKeyFirstThenListItem() {
    createTypeWithIndex("MixedRev", "m MAP", "tags LIST", "(m BY KEY, tags BY ITEM)");
    database.transaction(() -> database.command("sql", "INSERT INTO MixedRev SET name = 'a', tags = ['t1','t2'], m = {'k1':1}"));

    assertThat(count("MixedRev", "m CONTAINSKEY 'k1' AND tags CONTAINS 't2'")).isEqualTo(1L);
    assertThat(database.getSchema().getIndexByName("MixedRev[mbykey,tagsbyitem]").countEntries()).isEqualTo(2L);
  }

  // Regression: #12444
  @Test
  void maintainedOnUpdateAndDelete() {
    createTypeWithIndex("Upd", "m1 MAP", "m2 MAP", "(m1 BY KEY, m2 BY VALUE)");
    database.transaction(() -> database.command("sql", "INSERT INTO Upd SET name = 'a', m1 = {'k1':'x'}, m2 = {'p':'v1'}"));
    final Index index = database.getSchema().getIndexByName("Upd[m1bykey,m2byvalue]");

    // change only the second map: the keys of the first one stay, paired with the new values
    database.transaction(() -> database.command("sql", "UPDATE Upd SET m2 = {'p':'v2','q':'v3'} WHERE name = 'a'"));
    assertThat(count("Upd", "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'v1'")).isEqualTo(0L);
    assertThat(count("Upd", "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'v3'")).isEqualTo(1L);
    assertThat(index.countEntries()).isEqualTo(2L);

    // change only the first map
    database.transaction(() -> database.command("sql", "UPDATE Upd SET m1 = {'k9':'x'} WHERE name = 'a'"));
    assertThat(count("Upd", "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'v2'")).isEqualTo(0L);
    assertThat(count("Upd", "m1 CONTAINSKEY 'k9' AND m2 CONTAINSVALUE 'v2'")).isEqualTo(1L);
    assertThat(index.countEntries()).isEqualTo(2L);

    // two updates in one transaction diff against the snapshot of the first one
    database.transaction(() -> {
      database.command("sql", "UPDATE Upd SET m2 = {'z':'w1'} WHERE name = 'a'");
      database.command("sql", "UPDATE Upd SET m1 = {'k5':'x','k6':'y'} WHERE name = 'a'");
    });
    assertThat(count("Upd", "m1 CONTAINSKEY 'k6' AND m2 CONTAINSVALUE 'w1'")).isEqualTo(1L);
    assertThat(count("Upd", "m1 CONTAINSKEY 'k9' AND m2 CONTAINSVALUE 'w1'")).isEqualTo(0L);
    assertThat(index.countEntries()).isEqualTo(2L);

    // an empty map leaves no entry for the record
    database.transaction(() -> database.command("sql", "UPDATE Upd SET m1 = {} WHERE name = 'a'"));
    assertThat(index.countEntries()).isEqualTo(0L);

    database.transaction(() -> database.command("sql", "UPDATE Upd SET m1 = {'k1':'x'} WHERE name = 'a'"));
    assertThat(index.countEntries()).isEqualTo(1L);
    database.transaction(() -> database.command("sql", "DELETE FROM Upd WHERE name = 'a'"));
    assertThat(index.countEntries()).isEqualTo(0L);
    assertThat(count("Upd", "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'w1'")).isEqualTo(0L);
  }

  // Regression: #12444
  @Test
  void conditionOnTheFirstColumnAloneAgreesWithAScan() {
    createTypeWithIndex("Prefix", "m1 MAP", "m2 MAP", "(m1 BY KEY, m2 BY VALUE)");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Prefix SET name = 'full', m1 = {'k1':'x'}, m2 = {'p':'v1'}");
      database.command("sql", "INSERT INTO Prefix SET name = 'empty', m1 = {'k1':'x'}, m2 = {}");
      database.command("sql", "INSERT INTO Prefix SET name = 'missing', m1 = {'k1':'x'}");
    });

    // a record with no element in the second map has no entry: an index lookup on the first column alone would miss it
    assertThat(names("Prefix", "m1 CONTAINSKEY 'k1'")).containsExactlyInAnyOrder("full", "empty", "missing");
    // both columns bound: the index answers, and only the record holding both
    assertThat(explain("Prefix", BOTH_MAPS.replace("wanted", "v1"))).contains("FETCH FROM INDEX");
    assertThat(names("Prefix", "m1 CONTAINSKEY 'k1' AND m2 CONTAINSVALUE 'v1'")).containsExactly("full");
  }

  // Regression: #12444
  @Test
  void scalarPrefixOfAListItemIndexAgreesWithAScan() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Tagged");
      database.command("sql", "CREATE PROPERTY Tagged.name STRING");
      database.command("sql", "CREATE PROPERTY Tagged.tags LIST OF STRING");
      database.command("sql", "CREATE INDEX ON Tagged (name, tags BY ITEM) NOTUNIQUE");
      database.command("sql", "INSERT INTO Tagged SET name = 'x', tags = ['a']");
      database.command("sql", "INSERT INTO Tagged SET name = 'x', tags = []");
    });

    assertThat(count("Tagged", "name = 'x'")).isEqualTo(2L);
    assertThat(explain("Tagged", "name = 'x' AND tags CONTAINS 'a'")).contains("FETCH FROM INDEX");
    assertThat(count("Tagged", "name = 'x' AND tags CONTAINS 'a'")).isEqualTo(1L);
  }

  // Regression: #12444
  @Test
  void builtOverExistingData() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE Pre");
      database.command("sql", "CREATE PROPERTY Pre.m1 MAP");
      database.command("sql", "CREATE PROPERTY Pre.m2 MAP");
      database.command("sql", "INSERT INTO Pre SET m1 = {'k1':'v1','k2':'v2'}, m2 = {'a':'wanted'}");
      database.command("sql", "INSERT INTO Pre SET m1 = {'k3':'v1'}, m2 = {'a':'wanted'}");
    });
    database.command("sql", "CREATE INDEX ON Pre (m1 BY KEY, m2 BY VALUE) NOTUNIQUE");

    assertThat(database.getSchema().getIndexByName("Pre[m1bykey,m2byvalue]").countEntries()).isEqualTo(3L);
    assertThat(count("Pre", "m1 CONTAINSKEY 'k2' AND m2 CONTAINSVALUE 'wanted'")).isEqualTo(1L);
    assertThat(count("Pre", "m1 CONTAINSKEY 'k3' AND m2 CONTAINSVALUE 'wanted'")).isEqualTo(1L);
  }

  private void createTypeWithIndex(final String type, final String property1, final String property2, final String index) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
      database.command("sql", "CREATE PROPERTY " + type + "." + property1);
      if (property2 != null)
        database.command("sql", "CREATE PROPERTY " + type + "." + property2);
      database.command("sql", "CREATE INDEX ON " + type + " " + index + " NOTUNIQUE");
    });
  }

  private long count(final String type, final String where) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type + " WHERE " + where)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private List<String> names(final String type, final String where) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT name FROM " + type + " WHERE " + where)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }

  private String explain(final String type, final String where) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT count(*) AS c FROM " + type + " WHERE " + where)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }

  /*
   * Issue #12518: a composite index whose trailing column is {@code attrs BY KEY} holds no entry for a record whose map is empty
   * (or null, or absent), so a query that filters only on the leading scalar column and was answered by a prefix scan of that
   * index lost those records, and {@code count(*)} undercounted them. The index must never change the answer: every statement
   * that reads, counts, orders, groups, updates or deletes through the leading column answers the same on a type holding the index
   * as on an identical type without it. The fix is the guard of issue #12444 (a column left unbound that expands a collection
   * keeps the prefix scan off); this is the reporter's scenario and the grid of statements that go through the same planner step.
   */
  private static final String PLAIN   = "MapPrefixPlain";
  private static final String INDEXED = "MapPrefixExample";

  private void createPlainAndIndexedTypes() {
    for (final String type : new String[] { PLAIN, INDEXED }) {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".scope STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".attrs MAP");
        database.command("sql", "INSERT INTO " + type + " CONTENT {\"scope\":\"p\",\"attrs\":{}}");
        // two keys: the index holds this record twice, so an ordered walk of it would repeat the record
        database.command("sql", "INSERT INTO " + type + " CONTENT {\"scope\":\"p\",\"attrs\":{\"x\":1,\"z\":3}}");
        // a record with no map at all, and one with a null map
        database.command("sql", "INSERT INTO " + type + " CONTENT {\"scope\":\"p\"}");
        database.command("sql", "INSERT INTO " + type + " CONTENT {\"scope\":\"p\",\"attrs\":null}");
        database.command("sql", "INSERT INTO " + type + " CONTENT {\"scope\":\"q\",\"attrs\":{\"y\":2}}");
        database.command("sql", "INSERT INTO " + type + " CONTENT {\"scope\":\"q\",\"attrs\":{}}");
      });
    }
  }

  // Regression: #12518
  @Test
  void reporterScenarioAnswersTheSameBeforeAndAfterTheIndex() {
    createPlainAndIndexedTypes();
    final long before = countPrefixScan("scope = 'p'");
    assertThat(before).isEqualTo(4L);
    assertThat(selectAttrs("scope = 'p'")).hasSize(4);

    database.command("sql", "CREATE INDEX ON " + INDEXED + " (scope, attrs BY KEY) NOTUNIQUE");

    assertThat(countPrefixScan("scope = 'p'")).as("count(*) after the index").isEqualTo(before);
    assertThat(selectAttrs("scope = 'p'")).as("rows after the index").hasSize(4);
    assertThat(countRecords("scope = 'p'")).as("count() after the index").isEqualTo(before);
  }

  // Regression: #12518
  @Test
  void everyStatementThroughTheLeadingColumnAnswersLikeAnUnindexedType() {
    createPlainAndIndexedTypes();
    database.command("sql", "CREATE INDEX ON " + INDEXED + " (scope, attrs BY KEY) NOTUNIQUE");

    for (final String statement : new String[] {//
        "SELECT scope, attrs FROM %s WHERE scope = 'p'",//
        "SELECT count(*) AS c FROM %s WHERE scope = 'p'",//
        "SELECT count(@rid) AS c FROM %s WHERE scope = 'p'",//
        "SELECT count(*) AS c FROM %s",//
        "SELECT scope, attrs FROM %s WHERE scope IN ['p', 'q']",//
        "SELECT scope, attrs FROM %s WHERE scope > 'a'",//
        "SELECT scope, attrs FROM %s WHERE scope >= 'p' AND scope < 'q'",//
        "SELECT scope, attrs FROM %s WHERE scope LIKE 'p%%'",//
        "SELECT scope, attrs FROM %s WHERE scope = 'p' AND attrs IS NULL",//
        "SELECT scope, attrs FROM %s ORDER BY scope",//
        "SELECT scope, attrs FROM %s WHERE scope = 'p' ORDER BY scope",//
        "SELECT scope, attrs FROM %s ORDER BY scope DESC",//
        "SELECT scope, count(*) AS c FROM %s GROUP BY scope",//
        "SELECT DISTINCT scope FROM %s",//
        "SELECT scope, attrs FROM %s WHERE scope = 'q' AND attrs CONTAINSKEY 'y'",//
        "SELECT scope, attrs FROM %s WHERE scope = 'q' AND attrs CONTAINSKEY 'nope'" }) {
      final List<String> expected = rows(String.format(statement, PLAIN));
      assertThat(rows(String.format(statement, INDEXED))).as(statement).containsExactlyInAnyOrderElementsOf(expected);
    }
  }

  // Regression: #12518
  @Test
  void theIndexStillAnswersTheKeyedQuery() {
    createPlainAndIndexedTypes();
    database.command("sql", "CREATE INDEX ON " + INDEXED + " (scope, attrs BY KEY) NOTUNIQUE");

    assertThat(countPrefixScan("scope = 'p' AND attrs CONTAINSKEY 'x'")).isEqualTo(1L);
    assertThat(explainPrefixScan("scope = 'p' AND attrs CONTAINSKEY 'x'")).contains("FETCH FROM INDEX");
    assertThat(countPrefixScan("scope = 'q' AND attrs CONTAINSKEY 'y'")).isEqualTo(1L);
    assertThat(countPrefixScan("scope = 'q' AND attrs CONTAINSKEY 'x'")).isEqualTo(0L);
    // the prefix-only query is not answered from an index that cannot hold every record of it
    assertThat(explainPrefixScan("scope = 'p'")).doesNotContain("FETCH FROM INDEX");
  }

  // Regression: #12518
  @Test
  void updateAndDeleteThroughTheLeadingColumnReachEveryRecord() {
    createPlainAndIndexedTypes();
    database.command("sql", "CREATE INDEX ON " + INDEXED + " (scope, attrs BY KEY) NOTUNIQUE");

    database.transaction(() -> database.command("sql", "UPDATE " + INDEXED + " SET flag = true WHERE scope = 'p'"));
    assertThat(countRecords("scope = 'p' AND flag = true")).isEqualTo(4L);

    database.transaction(() -> database.command("sql", "DELETE FROM " + INDEXED + " WHERE scope = 'p'"));
    assertThat(countRecords("scope = 'p'")).isEqualTo(0L);
    assertThat(countRecords("scope = 'q'")).isEqualTo(2L);
  }

  // Regression: #12518
  @Test
  void mapKeyColumnFirstIsUnaffected() {
    createPlainAndIndexedTypes();
    // the report's workaround: the same two columns in the other order
    database.command("sql", "CREATE INDEX ON " + INDEXED + " (attrs BY KEY, scope) NOTUNIQUE");
    assertThat(countPrefixScan("scope = 'p'")).isEqualTo(4L);
    assertThat(selectAttrs("scope = 'p'")).hasSize(4);
  }

  private long countPrefixScan(final String where) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS total FROM " + INDEXED + " WHERE " + where)) {
      return ((Number) rs.next().getProperty("total")).longValue();
    }
  }

  private long countRecords(final String where) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS total FROM " + INDEXED + " WHERE " + where)) {
      return ((Number) rs.next().getProperty("total")).longValue();
    }
  }

  private List<Object> selectAttrs(final String where) {
    final List<Object> attrs = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT attrs FROM " + INDEXED + " WHERE " + where)) {
      while (rs.hasNext())
        attrs.add(rs.next().getProperty("attrs"));
    }
    return attrs;
  }

  private List<String> rows(final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.toJSON().toString());
      }
    }
    return rows;
  }

  private String explainPrefixScan(final String where) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT FROM " + INDEXED + " WHERE " + where)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }

  /*
   * Issue #12792: a whole-value index on a LIST or MAP property answers a lookup key that is not a collection (a map for a MAP
   * index) with no rows, as the same predicate does without the index, instead of a ClassCastException in the key comparison.
   * Type {@code P} carries the indexes, type {@code Q} holds the same row without them.
   */
  private void createScalarKeyTypes() {
    database.transaction(() -> {
      for (final String type : List.of("P", "Q")) {
        database.command("sql", "CREATE VERTEX TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".tags LIST OF STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".li LIST OF INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".l LIST");
        database.command("sql", "CREATE PROPERTY " + type + ".m MAP");
        database.command("sql", "INSERT INTO " + type + " SET tags = ['a', 'b'], li = [1, 2], l = [1, 'x'], m = {'a': 1}");
      }
      for (final String property : List.of("tags", "li", "l", "m"))
        database.command("sql", "CREATE INDEX ON P (" + property + ") NOTUNIQUE");
    });
  }

  // Regression: #12792
  @ParameterizedTest
  @ValueSource(strings = { //
      "tags = 5", "tags = true", "tags = date('2020-01-01', 'yyyy-MM-dd')", "tags IN [5, 6]", "tags > 5",
      "tags BETWEEN 1 AND 9", //
      "li = 5", "li = true", "li IN [5, 6]", "li > 5", "li < 5", "li BETWEEN 1 AND 9", "li = date('2020-01-01', 'yyyy-MM-dd')", //
      "l = 5", "l = true", "l IN [5, 6]", "l > 5", "l BETWEEN 1 AND 9", //
      "m = 5", "m = 'a'", "m IN [5, 'a']", "m > 5", "m BETWEEN 1 AND 9", //
      "li = [1, 2]", "li IN [[1, 2]]", "li IN [1, 2]", "tags = ['a', 'b']", "m = {'a': 1}" })
  void selectAnswersAsWithoutTheIndex(final String where) {
    createScalarKeyTypes();
    assertThat(sqlCount("SELECT FROM P WHERE " + where)).as(where).isEqualTo(sqlCount("SELECT FROM Q WHERE " + where));
  }

  // Regression: #12792
  /**
   * SQL compares a scalar with a list as the singleton list it converts the scalar to, so {@code li = 5} matches a stored
   * {@code [5]} (the list a LIST OF property stores for {@code SET li = 5}). Through the index the lookup has to find that row
   * too. Type {@code S} carries the indexes, type {@code T} holds the same row without them.
   */
  @ParameterizedTest
  @ValueSource(strings = { //
      "li = 5", "li IN [5]", "li IN [5, 6]", "li = 6", "li = '5'", "li = 5.0", "li = 5.5", "li = 'x'", "li = true",
      "li = date('2020-01-01', 'yyyy-MM-dd')", "li = [5]", "li IN [[5]]", //
      "tags = 's'", "tags IN ['s', 't']", "tags = 't'", "tags = ['s']", "tags = 5", "tags = date('2020-01-01', 'yyyy-MM-dd')", //
      "l = 9", "l IN [9]", "l = [9]", "l = 9.0", "l = 'x'", "l = true", "l = date('2020-01-01', 'yyyy-MM-dd')", //
      "m = 2", "m = {'b': 2}" })
  void singletonListAnswersAsWithoutTheIndex(final String where) {
    createScalarKeyTypes();
    createSingletonTypes();
    final long scanned = sqlCount("SELECT FROM T WHERE " + where);
    assertThat(sqlCount("SELECT FROM S WHERE " + where)).as(where).isEqualTo(scanned);
  }

  // Regression: #12792
  @Test
  void singletonListScalarLookupUsesTheIndex() {
    createScalarKeyTypes();
    createSingletonTypes();
    try (final ResultSet rs = database.query("sql", "SELECT FROM S WHERE li = 5")) {
      assertThat(rs.stream().count()).isEqualTo(1);
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX S[li]");
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM S WHERE li IN [5, 6]")) {
      assertThat(rs.stream().count()).isEqualTo(1);
    }
    database.transaction(() -> {
      assertThat(countScalarKey(database.command("sql", "UPDATE S SET x = 1 WHERE li = 5"))).isEqualTo(1L);
      assertThat(countScalarKey(database.command("sql", "DELETE FROM S WHERE tags = 's'"))).isEqualTo(1L);
    });
    assertThat(sqlCount("SELECT FROM S")).isZero();
  }

  // Regression: #12792
  /** openCypher keeps a scalar apart from a list ({@code [5] = 5} is false): the index answers no row there, as the scan does. */
  @Test
  void cypherKeepsAScalarApartFromASingletonList() {
    createScalarKeyTypes();
    createSingletonTypes();
    for (final Object p : List.of(5, "s", 9)) {
      for (final String property : List.of("li", "tags", "l")) {
        final long indexed = database.query("opencypher", "MATCH (n:S) WHERE n." + property + " = $p RETURN n", Map.of("p", p)).stream()
            .count();
        final long scanned = database.query("opencypher", "MATCH (n:T) WHERE n." + property + " = $p RETURN n", Map.of("p", p)).stream()
            .count();
        assertThat(indexed).as("%s = %s", property, p).isEqualTo(scanned).isZero();
      }
    }
  }

  private void createSingletonTypes() {
    database.transaction(() -> {
      for (final String type : List.of("S", "T")) {
        database.command("sql", "CREATE VERTEX TYPE " + type);
        database.command("sql", "CREATE PROPERTY " + type + ".tags LIST OF STRING");
        database.command("sql", "CREATE PROPERTY " + type + ".li LIST OF INTEGER");
        database.command("sql", "CREATE PROPERTY " + type + ".l LIST");
        database.command("sql", "CREATE PROPERTY " + type + ".m MAP");
        // li = 5 is stored as [5] (LIST OF coercion, #9028)
        database.command("sql", "INSERT INTO " + type + " SET tags = ['s'], li = 5, l = [9], m = {'b': 2}");
      }
      for (final String property : List.of("tags", "li", "l", "m"))
        database.command("sql", "CREATE INDEX ON S (" + property + ") NOTUNIQUE");
    });
    assertThat(sqlCount("SELECT FROM T WHERE li = [5]")).isEqualTo(1);
  }

  // Regression: #12792
  @Test
  void wholeListLookupStillUsesTheIndex() {
    createScalarKeyTypes();
    try (final ResultSet rs = database.query("sql", "SELECT FROM P WHERE li = [1, 2]")) {
      assertThat(rs.stream().count()).isEqualTo(1);
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX P[li]");
    }
  }

  // Regression: #12792
  @Test
  void deleteAndUpdateMatchNothing() {
    createScalarKeyTypes();
    database.transaction(() -> {
      for (final String type : List.of("P", "Q")) {
        assertThat(countScalarKey(database.command("sql", "DELETE FROM " + type + " WHERE tags = 5"))).isEqualTo(0L);
        assertThat(countScalarKey(database.command("sql", "DELETE FROM " + type + " WHERE m = 'a'"))).isEqualTo(0L);
        assertThat(countScalarKey(database.command("sql", "UPDATE " + type + " SET x = 1 WHERE li = 5"))).isEqualTo(0L);
      }
    });
    assertThat(sqlCount("SELECT FROM P")).isEqualTo(1);
  }

  // Regression: #12792
  @Test
  void cypherMatchAndMerge() {
    createScalarKeyTypes();
    for (final Object p : List.of(7, true, "a")) {
      final long indexed = database.query("opencypher", "MATCH (n:P) WHERE n.tags = $p RETURN n", Map.of("p", p)).stream().count();
      final long scanned = database.query("opencypher", "MATCH (n:Q) WHERE n.tags = $p RETURN n", Map.of("p", p)).stream().count();
      assertThat(indexed).as("p = %s", p).isEqualTo(scanned).isZero();
    }

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MERGE (n:P {tags: 5}) RETURN n")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
      try (final ResultSet rs = database.command("opencypher", "MERGE (n:P {l: 5}) RETURN n")) {
        assertThat(rs.stream().count()).isEqualTo(1);
      }
    });
    assertThat(sqlCount("SELECT FROM P")).isEqualTo(3);
  }

  private long sqlCount(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.stream().count();
    }
  }

  private static long countScalarKey(final ResultSet rs) {
    final List<Result> rows = new ArrayList<>();
    rs.stream().forEach(rows::add);
    rs.close();
    return rows.isEmpty() ? 0 : rows.getFirst().<Number>getProperty("count").longValue();
  }

  /*
   * A BY ITEM / BY KEY / BY VALUE index with {@code NULL_STRATEGY INDEX} holds an entry per element and none for a
   * null or missing collection, yet {@code p IS NULL} was answered by its null key and found nothing. SELECT, UPDATE and DELETE
   * must answer the records whose collection is null or missing, as a scan does.
   */

  // Regression: #15025
  @ParameterizedTest
  @CsvSource(quoteCharacter = '"', delimiter = '|', value = { "ByItem|LIST|BY ITEM|['a']|['b', null]",
      "ByKey|MAP|BY KEY|{'k':'v'}|{'k2':null}", "ByValue|MAP|BY VALUE|{'k':'v'}|{'k2':null}" })
  void isNullThroughCollectionIndexAgreesWithScan(final String type, final String propertyType, final String modifier,
      final String value, final String valueHoldingNull) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".p " + propertyType);
      database.command("sql", "CREATE INDEX ON " + type + " (p " + modifier + ") NOTUNIQUE NULL_STRATEGY INDEX");
      database.command("sql", "INSERT INTO " + type + " SET id = 1, p = " + value);
      database.command("sql", "INSERT INTO " + type + " SET id = 2, p = null");
      database.command("sql", "INSERT INTO " + type + " SET id = 3");
      // A collection that HOLDS a null is not a null collection: a null element must not be taken for one
      database.command("sql", "INSERT INTO " + type + " SET id = 4, p = " + valueHoldingNull);
    });

    assertThat(ids("SELECT id FROM " + type + " WHERE p IS NULL ORDER BY id")).containsExactly(2, 3);
    assertThat(ids("SELECT id FROM " + type + " WHERE NOT (p IS NOT NULL) ORDER BY id")).containsExactly(2, 3);
    // The index cannot name the records whose collection is null: the condition is answered by a scan
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT id FROM " + type + " WHERE p IS NULL")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("FETCH FROM INDEX");
    }

    database.transaction(() -> assertThat(count(
        database.command("sql", "UPDATE " + type + " SET touched = true WHERE p IS NULL"))).isEqualTo(2L));
    assertThat(ids("SELECT id FROM " + type + " WHERE touched = true ORDER BY id")).containsExactly(2, 3);

    database.transaction(() -> assertThat(count(database.command("sql", "DELETE FROM " + type + " WHERE p IS NULL"))).isEqualTo(2L));
    assertThat(ids("SELECT id FROM " + type + " ORDER BY id")).containsExactly(1, 4);
  }

  private List<Integer> ids(final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }

  private static long count(final ResultSet rs) {
    try (rs) {
      final Result result = rs.next();
      return result.<Number>getProperty("count").longValue();
    }
  }

  /*
   * A whole-value LIST index compared a lookup list with the stored lists element by element, and an element pair
   * the comparison cannot order (a date against a non-date string) threw, while the scan answers no rows.
   */

  // Regression: #13425
  @Test
  void sqlLookupListWithUnorderableElementAnswersNoRowAsTheScan() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.tags LIST OF STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO S SET tags = ['s']"));

    final String query = "SELECT FROM S WHERE tags = [date('2020-01-01', 'yyyy-MM-dd')]";
    assertThat(countBy("sql", query)).isEqualTo(0);

    database.command("sql", "CREATE INDEX ON S (tags) NOTUNIQUE");
    assertThat(countBy("sql", query)).isEqualTo(0);
  }

  // Regression: #13425
  @Test
  void untypedListIndexHoldsListsWhoseElementsCannotBeOrderedAgainstEachOther() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.tags LIST");
    database.command("sql", "CREATE INDEX ON S (tags) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO S SET tags = ['s']");
      database.command("sql", "INSERT INTO S SET tags = [date('2020-01-01', 'yyyy-MM-dd')]");
      database.command("sql", "INSERT INTO S SET tags = ['t']");
    });

    assertThat(countBy("sql", "SELECT FROM S WHERE tags = [date('2020-01-01', 'yyyy-MM-dd')]")).isEqualTo(1);
    assertThat(countBy("sql", "SELECT FROM S WHERE tags = ['s']")).isEqualTo(1);
    assertThat(countBy("sql", "SELECT FROM S WHERE tags = [date('2021-01-01', 'yyyy-MM-dd')]")).isEqualTo(0);
  }

  // Regression: #13425
  @Test
  void cypherLookupListWithUnorderableElementAnswersNoRowAsTheScan() {
    database.command("sql", "CREATE VERTEX TYPE S");
    database.command("sql", "CREATE PROPERTY S.tags LIST OF STRING");
    database.transaction(() -> database.command("sql", "INSERT INTO S SET tags = ['s']"));

    final String query = "MATCH (n:S) WHERE n.tags = [date('2020-01-01')] RETURN n";
    assertThat(countBy("opencypher", query)).isEqualTo(0);

    database.command("sql", "CREATE INDEX ON S (tags) NOTUNIQUE");
    assertThat(countBy("opencypher", query)).isEqualTo(0);
  }

  private long countBy(final String language, final String query) {
    try (final ResultSet rs = database.query(language, query)) {
      return rs.stream().count();
    }
  }
}
