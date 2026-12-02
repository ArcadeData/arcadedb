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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14957: {@code m CONTAINSVALUE (condition)} stored the parenthesized condition as a value to look up, so it was
 * evaluated once against the outer record and its boolean result searched among the map values. The condition is now
 * evaluated on every map value, as {@code CONTAINS (condition)} does on every list item: a map or a record is the current
 * record, any other value is {@code @this}.
 */
class Issue14957ContainsValueConditionTest extends TestHelper {

  @Test
  void conditionIsEvaluatedOnEveryMapValue() {
    createRecords(false);
    assertConditionForms();
  }

  @Test
  void conditionIsEvaluatedOnEveryMapValueWithByValueIndex() {
    createRecords(true);
    assertConditionForms();
  }

  @Test
  void parenthesizedValueIsStillAValue() {
    createRecords(false);
    assertThat(ids("m CONTAINSVALUE ('x')")).containsExactly(1);
    assertThat(ids("m CONTAINSVALUE (true)")).containsExactly(3);
    assertThat(ids("m CONTAINSVALUE 'x'")).containsExactly(1);
  }

  private void assertConditionForms() {
    assertThat(ids("m CONTAINSVALUE (@this = 'x')")).containsExactly(1);
    assertThat(ids("m CONTAINSVALUE (@this LIKE 'x')")).containsExactly(1);
    assertThat(ids("m CONTAINSVALUE (@this = 'z')")).isEmpty();
    assertThat(ids("m CONTAINSVALUE (@this = true)")).containsExactly(3);
    assertThat(ids("m CONTAINSVALUE (n = 1)")).containsExactly(2);
    assertThat(ids("NOT (m CONTAINSVALUE (@this = 'x'))")).containsExactly(2, 3);
    // the Result overload: the map comes from a subquery projection
    assertThat(idsFromSubquery("m CONTAINSVALUE (@this = 'x')")).containsExactly(1);
    assertThat(idsFromSubquery("m CONTAINSVALUE (@this = 'z')")).isEmpty();
    assertThat(idsFromSubquery("m CONTAINSVALUE (n = 2)")).containsExactly(2);
  }

  private void createRecords(final boolean index) {
    database.command("sql", "CREATE DOCUMENT TYPE M");
    database.command("sql", "CREATE PROPERTY M.m MAP");
    if (index)
      database.command("sql", "CREATE INDEX ON M (m BY VALUE) NOTUNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO M SET id = 1, m = {'a':'x','b':'y'}");
      database.command("sql", "INSERT INTO M SET id = 2, m = {'a':{'n':1},'b':{'n':2}}");
      database.command("sql", "INSERT INTO M SET id = 3, m = {'a':true,'b':null}");
    });
  }

  private List<Integer> ids(final String condition) {
    return collect(database.query("sql", "SELECT id FROM M WHERE " + condition + " ORDER BY id"));
  }

  private List<Integer> idsFromSubquery(final String condition) {
    return collect(database.query("sql", "SELECT id FROM (SELECT id, m FROM M) WHERE " + condition + " ORDER BY id"));
  }

  private static List<Integer> collect(final ResultSet rs) {
    final List<Integer> ids = new ArrayList<>();
    while (rs.hasNext())
      ids.add(rs.next().<Integer>getProperty("id"));
    return ids;
  }
}
