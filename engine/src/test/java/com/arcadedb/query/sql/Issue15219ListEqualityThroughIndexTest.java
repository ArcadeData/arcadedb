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
 * {@code tags = <value>} on a LIST property must answer through an index what the scan answers: the scan holds a one-item list
 * equal to its item ({@code ['a'] = 'a'}) and a longer list not equal to one of its items. A whole-value index looked the scalar
 * up as a key no entry has, a BY ITEM index answered every list holding the item, and a plan built for a scalar parameter on the
 * BY ITEM index was cached and reused for a list binding, which that index holds no entry for (issue #15219).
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

  @Test
  void theScanHoldsAOneItemListEqualToItsItem() {
    assertThat(names("SELECT name FROM NoIndex WHERE tags = 'a'")).containsExactly("a");
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aScalarLiteralAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("'a'", "'b'", "'z'", "['a']", "['a','b']", "[]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = " + value)).as(indexedType + " tags = " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = " + value));
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInListAnswersWhatTheScanAnswers(final String indexedType) {
    for (final String value : List.of("['a']", "['a','z']", "['b']", "[['a']]", "[['a','b']]", "[[]]"))
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN " + value)).as(indexedType + " tags IN " + value)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN " + value));
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anInParameterPlanIsNotReusedForAListOfLists(final String indexedType) {
    final List<Object> bindings = List.of(List.of("a"), List.of(List.of("a")), List.of(List.of()), List.of("b", "z"), List.of(List.of("a")));
    for (final Object binding : bindings)
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags IN ?", binding)).as(indexedType + " tags IN " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags IN ?", binding));
  }

  @Test
  void aValueInTheListStillUsesTheByItemIndex() {
    assertThat(names("SELECT name FROM ByItem WHERE 'b' IN tags")).containsExactly("ab");
    assertThat(names("SELECT name FROM ByItem WHERE tags = 'a'")).containsExactly("a");
    try (final ResultSet rs = database.query("sql", "EXPLAIN SELECT name FROM ByItem WHERE tags = 'a'")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("FETCH FROM INDEX");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aPlanCachedForOneBindingIsNotReusedForABindingOfAnotherShape(final String indexedType) {
    final List<Object> bindings = List.of("a", List.of("a"), List.of(), "b", List.of("a", "b"), "a");
    for (final Object binding : bindings)
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = ?", binding)).as(indexedType + " tags = " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = ?", binding));
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void aListFirstBindingDoesNotFixThePlanForAScalarBinding(final String indexedType) {
    final List<Object> bindings = List.of(List.of("a"), "a", List.of(), "a");
    for (final Object binding : bindings)
      assertThat(names("SELECT name FROM " + indexedType + " WHERE tags = ?", binding)).as(indexedType + " tags = " + binding)
          .isEqualTo(names("SELECT name FROM NoIndex WHERE tags = ?", binding));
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
