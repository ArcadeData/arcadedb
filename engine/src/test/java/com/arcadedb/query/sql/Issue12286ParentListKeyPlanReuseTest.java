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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An equality key read from the outer row ({@code $parent.$current.k}) changes from one outer row to the next, unlike
 * an input parameter. Whether an index may serve {@code tags = <key>} depends on the key's value (an empty list or a
 * list against a {@code BY ITEM} index has no entry for it, #10448), so the subquery's index choice must not be made
 * from the first outer row's value and then reused for the later rows (issue #12286 review).
 * <p>
 * Each query runs against an indexed type and an identical type without the index; the scan answers what the SQL
 * means, and the indexed type must answer the same for every outer row.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue12286ParentListKeyPlanReuseTest extends TestHelper {

  @Override
  protected void beginTest() {
    for (final String type : List.of("Plain", "ByItem", "NoIndex")) {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".tags LIST OF STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".name STRING");
    }
    database.command("sql", "CREATE INDEX ON Plain (tags) NOTUNIQUE");
    database.command("sql", "CREATE INDEX ON ByItem (tags BY ITEM) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Outer3");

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
  void aNonEmptyListFirstRowDoesNotFixThePlanForTheNextRows(final String indexedType) {
    outerRows(List.of("a"), List.of(), List.of("a", "b"), List.of("b"));
    assertSameAsScan(indexedType);
  }

  @ParameterizedTest
  @ValueSource(strings = { "Plain", "ByItem" })
  void anEmptyListFirstRowDoesNotFixThePlanForTheNextRows(final String indexedType) {
    outerRows(List.of(), List.of("a"), List.of("a", "b"));
    assertSameAsScan(indexedType);
  }

  @Test
  void aScalarFirstRowDoesNotFixTheByItemPlanForTheListRows() {
    // a scalar key alone would pick the BY ITEM index; the next row's list has no entry in it
    outerRows("a", List.of("a"), List.of(), List.of("a", "b"));
    assertSameAsScan("ByItem");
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
      final List<String> expected = rows(sql.formatted("NoIndex"));
      assertThat(expected).as("the scan answers every outer row").isNotEmpty();
      assertThat(rows(sql.formatted(indexedType))).as(sql.formatted(indexedType)).isEqualTo(expected);
    }
  }

  private List<String> rows(final String sql) {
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
