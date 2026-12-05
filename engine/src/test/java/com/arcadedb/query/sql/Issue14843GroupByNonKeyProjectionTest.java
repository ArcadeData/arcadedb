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
 * Issue #14843: a GROUP BY on a plain key with no aggregate in the projection answered null for every non-key item, while the
 * same item answered a value of the group as soon as an aggregate was projected beside it. Issue #14844: two refusals of an
 * aggregate the statement cannot compute were raised as a server fault instead of a {@link CommandSemanticException}.
 */
class Issue14843GroupByNonKeyProjectionTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.transaction(() -> database.command("sql", "INSERT INTO T CONTENT [{\"g\":\"a\",\"v\":1},{\"g\":\"b\",\"v\":10}]"));
  }

  @Test
  void nonKeyItemWithoutAggregateAnswersTheGroupValue() {
    assertThat(column("SELECT g, v AS x FROM T GROUP BY g ORDER BY g", "x")).containsExactly(1, 10);
    assertThat(column("SELECT g, v.asString() AS x FROM T GROUP BY g ORDER BY g", "x")).containsExactly("1", "10");
    assertThat(column("SELECT g, abs(v) AS x FROM T GROUP BY g ORDER BY g", "x")).containsExactly(1, 10);
  }

  @Test
  void sameValueWithAndWithoutAggregate() {
    assertThat(column("SELECT g, v AS x FROM T GROUP BY g ORDER BY g", "x"))
        .isEqualTo(column("SELECT g, v AS x, count(*) AS c FROM T GROUP BY g ORDER BY g", "x"));
  }

  @Test
  void groupByAliasOfComputedItemWithoutAggregate() {
    assertThat(column("SELECT g.toUpperCase() AS k FROM T GROUP BY k ORDER BY k", "k")).containsExactly("A", "B");
    assertThat(column("SELECT g.toUpperCase() AS k, v AS x FROM T GROUP BY k ORDER BY k", "x")).containsExactly(1, 10);
  }

  @Test
  void keyOnlyProjectionsStillGroup() {
    assertThat(column("SELECT g FROM T GROUP BY g ORDER BY g", "g")).containsExactly("a", "b");
    assertThat(column("SELECT g AS k FROM T GROUP BY g ORDER BY k", "k")).containsExactly("a", "b");
  }

  @Test
  void mixingAggregateAndRecordValueIsAClientError() {
    assertThatThrownBy(() -> column("SELECT g, sum(v) + v AS x FROM T GROUP BY g", "x"))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot mix aggregate");
    assertThatThrownBy(() -> column("SELECT g, [sum(v), v] AS x FROM T GROUP BY g", "x"))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot mix aggregate");
  }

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
