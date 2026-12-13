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
  void computedKeyAndComputedItems() {
    assertThat(column("SELECT g.toUpperCase() AS u, v AS x FROM T GROUP BY g.toUpperCase() ORDER BY u", "x")).containsExactly(1, 10);
    assertThat(column("SELECT v AS x FROM T GROUP BY v + 1 ORDER BY x", "x")).containsExactly(1, 10);
    assertThat(column("SELECT g, v FROM T GROUP BY g ORDER BY v DESC", "v")).containsExactly(10, 1);
  }

  @Test
  void plainFieldAliasAsKey() {
    assertThat(column("SELECT g AS k FROM T GROUP BY k ORDER BY k", "k")).containsExactly("a", "b");
    assertThat(column("SELECT g AS k, v AS x FROM T GROUP BY k ORDER BY k DESC", "x")).containsExactly(10, 1);
  }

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
