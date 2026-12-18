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
 * distributed under the License is distributed on an "AS IS" basis,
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code =} and {@code IN} on a LIST property: an index (whole-list or BY ITEM) must never change the answer, and a plan built for
 * one binding of the value must not be reused for a binding the chosen index cannot serve. Each query runs against an indexed type
 * and an identical type without the index; the scan answers what the SQL means.
 * <p>
 * A BY ITEM index holds one entry per item, so it has no entry for a list value ({@code tags = ['a']}, {@code tags IN [['a']]}) and
 * refuses it. {@code tags = 'a'} matches the one-item list {@code ['a']} only, as the scan does; "the list holds the item" is
 * {@code tags CONTAINS 'a'}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ListPropertyIndexEqualityTest extends TestHelper {

  @Override
  protected void beginTest() {
    createListTypes();
    createOuterType();
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aListLiteralAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("['a']", "['a','b']", "[]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = " + value)).as(indexedType + " tags = " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = " + value));
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aScalarLiteralAnswersWhatTheScanAnswers(final String indexedType) {
    // the scan reads a one-item list as equal to its item: ['a'] = 'a' matches, ['a','b'] = 'a' does not, and an index must not
    // change that answer (part 1 of issue #15219: a BY ITEM index answered every list holding the item)
    assertThat(names("SELECT name FROM NoIndex WHERE tags = 'a'")).containsExactly("a");
    for (final String condition : List.of("tags = 'a'", "'a' = tags", "tags = 'b'", "tags = 'z'", "NOT (tags <> 'a')",
        "tags = 'a' AND name = 'ab'", "tags = 'a' OR tags = 'b'", "tags = 'a' AND tags = 'b'"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE " + condition)).as(indexedType + " " + condition)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE " + condition));
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void everyBindingOfAScalarEqualityAnswersWhatTheScanAnswers(final String indexedType) {
    final List<Object> bindings = List.of("a", List.of("a"), List.of(), "b", List.of("a", "b"), "a", "z", List.of("a"));
    for (final Object binding : bindings) {
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = ?", binding)).as(indexedType + " tags = ? " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = ?", binding));
      final Map<String, Object> named = Map.of("p", binding);
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = :p", named)).as(indexedType + " tags = :p " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = :p", named));
    }
    // the named binding reaches the query: a vacuous comparison of two empty answers would pass as well
    assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = :p", Map.of("p", "a"))).containsExactly("a");
  }

  // Regression: #15219
  @Test
  void aScalarEqualityOnAByItemIndexIsCheckedOnTheRowsTheIndexReturns() {
    // the index still narrows the candidates: the condition is not left to a full scan
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT name FROM ByItem WHERE tags = 'a'")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
    // a composite index with a BY ITEM column answers the same way
    database.command("sql", "CREATE DOCUMENT TYPE Composite");
    database.command("sql", "CREATE PROPERTY Composite.tags LIST OF STRING");
    database.command("sql", "CREATE PROPERTY Composite.name STRING");
    database.command("sql", "CREATE INDEX ON Composite (name, tags BY ITEM) NOTUNIQUE");
    database.transaction(() -> {
      database.newDocument("Composite").set("tags", List.of("a")).set("name", "x").save();
      database.newDocument("Composite").set("tags", List.of("a", "b")).set("name", "x").save();
    });
    assertThat(database.query("sql", "SELECT FROM Composite WHERE name = 'x' AND tags = 'a'").stream().count()).isEqualTo(1L);
    assertThat(database.query("sql", "SELECT FROM Composite WHERE name = 'x' AND tags = ?", "a").stream().count()).isEqualTo(1L);
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aPlanCachedForAScalarBindingIsNotReusedForAListBinding(final String indexedType) {
    // the issue's sequence: the scalar binding first, so its plan is the one in the cache when the list bindings run
    final List<Object> bindings = List.of("a", List.of("a"), List.of(), "b", List.of("a", "b"), "a", List.of("a"));
    for (final Object binding : bindings)
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = ?", binding)).as(indexedType + " tags = " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = " + literal(binding)));
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInOfNestedListsAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("[['a']]", "[['a','b']]", "[[]]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN " + value)).as(indexedType + " tags IN " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN " + value));
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInPlanCachedForScalarItemsIsNotReusedForNestedLists(final String indexedType) {
    final List<List<Object>> bindings = List.of(List.of("a"), List.of(List.of("a")), List.of(List.of()), List.of("b", "z"),
        List.of(List.of("a", "b")));
    for (final List<Object> binding : bindings) {
      final String literal = "[" + String.join(",", binding.stream().map(ListPropertyIndexEqualityTest::literal).toList()) + "]";
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN ?", binding)).as(indexedType + " tags IN " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN " + literal));
    }
  }

  // Regression: #15219
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInOfScalarsAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("['a']", "['b']", "['a','b']", "['z']", "['a',['a','b']]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN " + value)).as(indexedType + " tags IN " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN " + value));
  }

  // Regression: #15219
  @Test
  void anInOfAComputedValueIsNotEvaluatedToPlanTheByItemIndex() {
    // the shape of a computed value is known only by invoking it, which planning must not do (issue #6179): the type is scanned
    // the scalar one would be an item key: only the guard against evaluating it keeps it off the index
    for (final String value : List.of("['A'.toLowerCase()]", "[['A'.toLowerCase()]]", "[[['a','b'].size()]]")) {
      assertThat(names("SELECT name FROM ByItem WHERE tags IN " + value)).as("ByItem tags IN " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN " + value));
      try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT name FROM ByItem WHERE tags IN " + value)) {
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(value).doesNotContain("FETCH FROM INDEX");
      }
    }
  }

  // Regression: #15219
  @Test
  void aScalarStillUsesTheByItemIndex() {
    assertThat(names("SELECT name FROM ByItem WHERE 'b' IN tags")).containsExactly("ab");
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT name FROM ByItem WHERE tags = 'a'")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT name FROM ByItem WHERE tags = ?", "a")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT name FROM ByItem WHERE tags = ?", List.of("a"))) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("FETCH FROM INDEX");
    }
  }

  // Regression: #12286
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aNonEmptyListFirstRowDoesNotFixThePlanForTheNextRows(final String indexedType) {
    outerRows(List.of("a"), List.of(), List.of("a", "b"), List.of("b"));
    assertSameAsScan(indexedType);
  }

  // Regression: #12286
  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anEmptyListFirstRowDoesNotFixThePlanForTheNextRows(final String indexedType) {
    outerRows(List.of(), List.of("a"), List.of("a", "b"));
    assertSameAsScan(indexedType);
  }

  // Regression: #12286
  @Test
  void aScalarFirstRowDoesNotFixTheByItemPlanForTheListRows() {
    // a scalar key alone would pick the BY ITEM index; the next row's list has no entry in it
    outerRows("a", List.of("a"), List.of(), List.of("a", "b"));
    assertSameAsScan("ByItem");
  }

  private void createListTypes() {
    for (final String type : List.of("Plain", "ByItem", "NoIndex")) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".tags LIST OF STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
    }
    database.command("sql", "CREATE INDEX ON Plain (tags) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON ByItem (tags BY ITEM) NOTUNIQUE");

    database.transaction(() -> {
      for (final String type : List.of("Plain", "ByItem", "NoIndex")) {
        database.newDocument(type).set("tags", List.of("a")).set("name", "a").save();
        database.newDocument(type).set("tags", List.of()).set("name", "empty").save();
        database.newDocument(type).set("tags", List.of("a", "b")).set("name", "ab").save();
      }
    });
  }

  private void createOuterType() {
    database.command("sql", "CREATE DOCUMENT TYPE Outer3");
  }

  private static String literal(final Object value) {
    if (value instanceof List<?> list)
      return "[" + String.join(",", list.stream().map(ListPropertyIndexEqualityTest::literal).toList()) + "]";
    return "'" + value + "'";
  }

  private List<String> names(final String sql, final Map<String, Object> params) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, params)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    names.sort(null);
    return names;
  }

  private List<String> names(final String sql, final Object... args) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, args)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    names.sort(null);
    return names;
  }

  private void outerRows(final Object... keys) {
    database.transaction(() -> {
      for (int i = 0; i < keys.length; i++)
        database.newDocument("Outer3").set("id", i + 1).set("k", keys[i]).save();
    });
  }

  private void assertSameAsScan(final String indexedType) {
    final String let = "SELECT id, $n.name AS names FROM Outer3 LET $n = (SELECT name FROM %s WHERE tags = $parent.$current.k) ORDER BY id";
    final String projection = "SELECT id, (SELECT name FROM %s WHERE tags = $parent.$current.k).name AS names FROM Outer3 ORDER BY id";
    for (final String sql : List.of(let, projection)) {
      final List<String> expected = namesPerOuterRow(sql.formatted("NoIndex"));
      assertThat(expected).as("the scan answers every outer row").isNotEmpty();
      assertThat(namesPerOuterRow(sql.formatted(indexedType))).as(sql.formatted(indexedType)).isEqualTo(expected);
    }
  }

  private List<String> namesPerOuterRow(final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final Object names = r.getProperty("names");
        final List<String> list = names instanceof List<?> l ? l.stream().map(String::valueOf).sorted().toList() :
            names == null ? List.of() : List.of(String.valueOf(names));
        rows.add(r.getProperty("id") + "->" + String.join(",", list));
      }
    }
    return rows;
  }
}
