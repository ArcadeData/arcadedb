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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;


/**
 * A plan built for one binding of {@code tags = ?} or {@code tags IN ?} on a LIST property must not be reused for a binding the
 * chosen index cannot serve. A BY ITEM index holds one entry per item, so it has no entry for a list value ({@code tags = ['a']},
 * {@code tags IN [['a']]}) and refuses it, but the refusal was taken only when the value was a list: the plan built for a scalar
 * binding was cached and answered the next list binding with no row (issue #15219).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue15219ListEqualityThroughIndexTest extends TestHelper {

  @Override
  protected void beginTest() {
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

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aListLiteralAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("['a']", "['a','b']", "[]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = " + value)).as(indexedType + " tags = " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = " + value));
  }

  @Test
  void aScalarLiteralOnAWholeListIndexAnswersWhatTheScanAnswers() {
    for (final String value : List.of("'a'", "'b'", "'z'"))
      assertThat(names("SELECT name FROM Plain WHERE tags = " + value)).as("Plain tags = " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = " + value));
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aPlanCachedForAScalarBindingIsNotReusedForAListBinding(final String indexedType) {
    // the issue's sequence: the scalar binding first, so its plan is the one in the cache when the list bindings run
    final List<Object> bindings = List.of("a", List.of("a"), List.of(), "b", List.of("a", "b"), "a", List.of("a"));
    for (final Object binding : bindings)
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = ?", binding)).as(indexedType + " tags = " + binding)
          .isEqualTo(names("SELECT name FROM " + (binding instanceof List ? "NoIndex" : indexedType) + " WHERE tags = "
              + literal(binding)));
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInOfNestedListsAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("[['a']]", "[['a','b']]", "[[]]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN " + value)).as(indexedType + " tags IN " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN " + value));
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInPlanCachedForScalarItemsIsNotReusedForNestedLists(final String indexedType) {
    final List<List<Object>> bindings = List.of(List.of("a"), List.of(List.of("a")), List.of(List.of()), List.of("b", "z"),
        List.of(List.of("a", "b")));
    for (final List<Object> binding : bindings) {
      final boolean nested = binding.get(0) instanceof List;
      final String literal = "[" + String.join(",", binding.stream().map(Issue15219ListEqualityThroughIndexTest::literal).toList()) + "]";
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN ?", binding)).as(indexedType + " tags IN " + binding)
          .isEqualTo(names("SELECT name FROM " + (nested ? "NoIndex" : indexedType) + " WHERE tags IN " + literal));
    }
  }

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

  private static String literal(final Object value) {
    if (value instanceof List<?> list)
      return "[" + String.join(",", list.stream().map(Issue15219ListEqualityThroughIndexTest::literal).toList()) + "]";
    return "'" + value + "'";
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
}
