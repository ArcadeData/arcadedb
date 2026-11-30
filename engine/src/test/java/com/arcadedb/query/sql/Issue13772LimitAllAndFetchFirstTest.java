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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13772: the two other row-limiting forms PostgreSQL clients and ORMs emit, {@code LIMIT ALL} and the SQL:2008
 * {@code FETCH { FIRST | NEXT } [n] { ROW | ROWS } ONLY}, were refused by the SQL grammar. {@code LIMIT ALL} is no limit at all,
 * and the {@code FETCH} form is {@code LIMIT n} ({@code n} defaults to 1), combined with {@code OFFSET} / {@code SKIP} in either
 * order.
 */
class Issue13772LimitAllAndFetchFirstTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE PROPERTY P.id INTEGER");
      for (int i = 0; i < 10; i++)
        database.command("sql", "INSERT INTO P SET id = ?", i);
    });
  }

  @Test
  void limitAllReturnsEveryRow() {
    assertThat(ids("SELECT id FROM P ORDER BY id LIMIT ALL")).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    assertThat(ids("SELECT id FROM P LIMIT ALL")).hasSize(10);
    assertThat(ids("SELECT FROM P LIMIT ALL")).hasSize(10);
    assertThat(ids("select id from P order by id limit all")).hasSize(10);
  }

  @Test
  void limitAllCombinesWithOffsetInEitherOrder() {
    assertThat(ids("SELECT id FROM P ORDER BY id LIMIT ALL OFFSET 7")).containsExactly(7, 8, 9);
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 7 LIMIT ALL")).containsExactly(7, 8, 9);
    assertThat(ids("SELECT id FROM P ORDER BY id SKIP 7 LIMIT ALL")).containsExactly(7, 8, 9);
  }

  @Test
  void fetchFirstIsALimit() {
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH FIRST 2 ROWS ONLY")).containsExactly(0, 1);
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH NEXT 2 ROWS ONLY")).containsExactly(0, 1);
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH FIRST 3 ROW ONLY")).containsExactly(0, 1, 2);
    assertThat(ids("select id from P order by id fetch next 3 rows only")).containsExactly(0, 1, 2);
    // directly after the FROM target, where FETCH could otherwise be read as an alias
    assertThat(ids("SELECT FROM P FETCH NEXT 2 ROWS ONLY")).hasSize(2);
    assertThat(ids("SELECT FROM P p FETCH FIRST 2 ROWS ONLY")).hasSize(2);
  }

  @Test
  void fetchFirstWithoutACountIsOneRow() {
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH FIRST ROW ONLY")).containsExactly(0);
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH NEXT ROWS ONLY")).containsExactly(0);
  }

  @Test
  void fetchFirstCombinesWithOffsetAndSkipInEitherOrder() {
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 1 FETCH FIRST 2 ROWS ONLY")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH NEXT 2 ROWS ONLY OFFSET 1")).containsExactly(1, 2);
    assertThat(ids("SELECT id FROM P ORDER BY id SKIP 4 FETCH NEXT 3 ROWS ONLY")).containsExactly(4, 5, 6);
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 9 FETCH FIRST ROW ONLY")).containsExactly(9);
  }

  @Test
  void offsetTakesTheRowsNoiseWord() {
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 2 ROWS FETCH NEXT 2 ROWS ONLY")).containsExactly(2, 3);
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 8 ROW")).containsExactly(8, 9);
    assertThat(ids("SELECT id FROM P ORDER BY id FETCH FIRST 2 ROWS ONLY OFFSET 5 ROWS")).containsExactly(5, 6);
    assertThat(ids("SELECT id FROM P ORDER BY id LIMIT 1 OFFSET 4 ROWS")).containsExactly(4);
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET ? ROWS FETCH FIRST ? ROWS ONLY", 6, 2)).containsExactly(6, 7);
    assertThat(ids("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 7 ROWS FETCH FIRST 2 ROWS ONLY")).containsExactly(7, 8);
  }

  @Test
  void fetchFirstAcceptsAParameter() {
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET ? FETCH FIRST ? ROWS ONLY", 3, 2)).containsExactly(3, 4);
  }

  @Test
  void theNewFormsWorkOnAMatchStatement() {
    assertThat(ids("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 3 FETCH FIRST 2 ROWS ONLY")).containsExactly(3, 4);
    assertThat(ids("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 8 LIMIT ALL")).containsExactly(8, 9);
  }

  @Test
  void theNewFormsWorkOnUpdateAndDelete() {
    database.transaction(() -> database.command("sql", "UPDATE P SET tag = 'x' LIMIT ALL"));
    assertThat(ids("SELECT id FROM P WHERE tag = 'x'")).hasSize(10);

    database.transaction(() -> database.command("sql", "UPDATE P SET tag = 'y' FETCH FIRST 3 ROWS ONLY"));
    assertThat(ids("SELECT id FROM P WHERE tag = 'y'")).hasSize(3);

    database.transaction(() -> database.command("sql", "DELETE FROM P WHERE tag = 'y' FETCH FIRST ROW ONLY"));
    assertThat(ids("SELECT id FROM P")).hasSize(9);

    database.transaction(() -> database.command("sql", "DELETE FROM P LIMIT ALL"));
    assertThat(ids("SELECT id FROM P")).isEmpty();
  }

  @Test
  void theNewKeywordsAreStillIdentifiers() {
    database.transaction(() -> database.command("sql",
        "INSERT INTO P SET id = 100, fetch = 1, first = 2, next = 3, row = 4, rows = 5, only = 6, all = 7"));

    try (final ResultSet rs = database.query("sql",
        "SELECT fetch, first, next, row, rows, only, all FROM P WHERE fetch = 1 AND first = 2 AND next = 3 AND row = 4"
            + " AND rows = 5 AND only = 6 AND all = 7")) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("fetch")).isEqualTo(1);
      assertThat(row.<Integer>getProperty("first")).isEqualTo(2);
      assertThat(row.<Integer>getProperty("next")).isEqualTo(3);
      assertThat(row.<Integer>getProperty("row")).isEqualTo(4);
      assertThat(row.<Integer>getProperty("rows")).isEqualTo(5);
      assertThat(row.<Integer>getProperty("only")).isEqualTo(6);
      assertThat(row.<Integer>getProperty("all")).isEqualTo(7);
      assertThat(rs.hasNext()).isFalse();
    }

    // an alias spelled like one of them, and the first() function
    try (final ResultSet rs = database.query("sql", "SELECT first(id) AS first FROM P WHERE id = 100")) {
      assertThat(rs.next().<Object>getProperty("first")).isEqualTo(100);
    }
    assertThat(ids("SELECT id FROM P rows WHERE rows.id = 100")).containsExactly(100);
  }

  @Test
  void fetchWithTiesIsRefused() {
    assertThatThrownBy(() -> ids("SELECT id FROM P ORDER BY id FETCH FIRST 2 ROWS WITH TIES"))
        .isInstanceOf(CommandSQLParsingException.class);
  }

  @Test
  void theFetchFormRendersAsALimit() {
    final String rendered = ((DatabaseInternal) database).getStatementCache().get("SELECT id FROM P OFFSET 1 FETCH FIRST 2 ROWS ONLY").toString();
    assertThat(rendered).contains("LIMIT 2").contains("SKIP 1");
    assertThat(((DatabaseInternal) database).getStatementCache().get("SELECT id FROM P LIMIT ALL").toString()).doesNotContain("LIMIT");
  }

  private List<Integer> ids(final String query, final Object... params) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = params.length == 0 ? database.command("sql", query) : database.command("sql", query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ids.add(row.<Integer>getProperty("id"));
      }
    }
    return ids;
  }
}
