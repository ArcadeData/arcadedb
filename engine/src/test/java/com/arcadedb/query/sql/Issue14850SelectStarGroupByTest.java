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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14850: a {@code *} with a GROUP BY or beside an aggregate answered a NullPointerException ({@code SELECT * FROM T GROUP BY g})
 * or a literal column named {@code "*"} holding null ({@code SELECT *, count(*) FROM T}). A {@code *} stands for the fields of one
 * record, and a group has no single record to expand: the statement is now refused as a client error.
 */
class Issue14850SelectStarGroupByTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> database.command("sql", "INSERT INTO T CONTENT [{\"g\":\"a\",\"v\":1},{\"g\":\"b\",\"v\":2}]"));
  }

  @Test
  void starWithGroupByOrAggregateIsRefused() {
    for (final String query : List.of(//
        "SELECT * FROM T GROUP BY g", //
        "SELECT *, count(*) AS c FROM T GROUP BY g", //
        "SELECT *, count(*) AS c FROM T", //
        "SELECT g, * FROM T GROUP BY g", //
        "SELECT *, g FROM T GROUP BY g", //
        "SELECT *, v FROM T GROUP BY g", //
        "SELECT *, count(*) + 1 AS c FROM T", //
        "SELECT FROM (SELECT *, count(*) AS c FROM T)", //
        "SELECT count(*) AS c FROM (SELECT * FROM T GROUP BY g)"))
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("cannot be projected with GROUP BY");
  }

  @Test
  void starWithoutGroupByOrAggregateIsUnchanged() {
    final List<Result> rows = rows("SELECT *, v AS x FROM T ORDER BY g");
    assertThat(rows).hasSize(2);
    assertThat(rows.getFirst().getPropertyNames()).contains("g", "v", "x");
    assertThat(rows.getFirst().<String>getProperty("g")).isEqualTo("a");

    // #8973: an aggregate only in ORDER BY keeps every record
    assertThat(rows("SELECT * FROM T ORDER BY count(*)")).hasSize(2);
    assertThat(rows("SELECT DISTINCT * FROM T")).hasSize(2);
    assertThat(rows("SELECT count(*) AS c FROM T").getFirst().<Number>getProperty("c").intValue()).isEqualTo(2);
    assertThat(rows("SELECT g, count(*) AS c FROM T GROUP BY g")).hasSize(2);
  }

  @Test
  void starOfASubqueryUnderAnAggregateIsUnchanged() {
    assertThat(rows("SELECT count(*) AS c FROM (SELECT * FROM T)").getFirst().<Number>getProperty("c").intValue()).isEqualTo(2);

    final List<Result> groups = rows("SELECT g, sum(v) AS s FROM (SELECT * FROM T) GROUP BY g ORDER BY g");
    assertThat(groups).hasSize(2);
    assertThat(groups.getFirst().<String>getProperty("g")).isEqualTo("a");
    assertThat(groups.getFirst().<Number>getProperty("s").intValue()).isEqualTo(1);
    assertThat(groups.get(1).<String>getProperty("g")).isEqualTo("b");
    assertThat(groups.get(1).<Number>getProperty("s").intValue()).isEqualTo(2);

    // the * expands the single aggregated row of the subquery
    final List<Result> outer = rows("SELECT * FROM (SELECT count(*) AS c FROM T)");
    assertThat(outer).hasSize(1);
    assertThat(outer.getFirst().<Number>getProperty("c").intValue()).isEqualTo(2);
  }

  private List<Result> rows(final String query) {
    final List<Result> result = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        result.add(rs.next());
    }
    return result;
  }
}
