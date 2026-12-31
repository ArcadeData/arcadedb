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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandSQLParsingException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LimitSkipStepTest extends TestHelper {

  @Test
  void shouldLimitResults() {
    database.getSchema().createDocumentType("TestLimit");

    database.transaction(() -> {
      for (int i = 0; i < 100; i++) {
        database.newDocument("TestLimit").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestLimit LIMIT 10");

    int count = 0;
    while (result.hasNext()) {
      result.next();
      count++;
    }

    assertThat(count).isEqualTo(10);
    result.close();
  }

  @Test
  void shouldSkipResults() {
    database.getSchema().createDocumentType("TestSkip");

    database.transaction(() -> {
      for (int i = 0; i < 20; i++) {
        database.newDocument("TestSkip").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestSkip SKIP 15");

    int count = 0;
    while (result.hasNext()) {
      result.next();
      count++;
    }

    assertThat(count).isEqualTo(5); // 20 - 15 = 5
    result.close();
  }

  @Test
  void shouldCombineLimitAndSkip() {
    database.getSchema().createDocumentType("TestPagination");

    database.transaction(() -> {
      for (int i = 0; i < 100; i++) {
        database.newDocument("TestPagination").set("value", i).save();
      }
    });

    // Second page of 10 records
    final ResultSet result = database.query("sql", "SELECT FROM TestPagination SKIP 10 LIMIT 10");

    int count = 0;
    while (result.hasNext()) {
      result.next();
      count++;
    }

    assertThat(count).isEqualTo(10);
    result.close();
  }

  @Test
  void shouldHandleLimitZero() {
    database.getSchema().createDocumentType("TestLimitZero");

    database.transaction(() -> {
      for (int i = 0; i < 10; i++) {
        database.newDocument("TestLimitZero").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestLimitZero LIMIT 0");

    assertThat(result.hasNext()).isFalse();
    result.close();
  }

  @Test
  void shouldHandleSkipGreaterThanResultSize() {
    database.getSchema().createDocumentType("TestSkipLarge");

    database.transaction(() -> {
      for (int i = 0; i < 10; i++) {
        database.newDocument("TestSkipLarge").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestSkipLarge SKIP 20");

    assertThat(result.hasNext()).isFalse();
    result.close();
  }

  @Test
  void shouldHandleLimitGreaterThanResultSize() {
    database.getSchema().createDocumentType("TestLimitLarge");

    database.transaction(() -> {
      for (int i = 0; i < 5; i++) {
        database.newDocument("TestLimitLarge").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestLimitLarge LIMIT 100");

    int count = 0;
    while (result.hasNext()) {
      result.next();
      count++;
    }

    assertThat(count).isEqualTo(5); // Only 5 records exist
    result.close();
  }

  @Test
  void shouldWorkWithOrderBy() {
    database.getSchema().createDocumentType("TestOrderLimit");

    database.transaction(() -> {
      for (int i = 0; i < 20; i++) {
        database.newDocument("TestOrderLimit").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestOrderLimit ORDER BY value DESC LIMIT 5");

    int count = 0;
    int lastValue = Integer.MAX_VALUE;
    while (result.hasNext()) {
      final Result item = result.next();
      final int value = item.getProperty("value");
      assertThat(value).isLessThan(lastValue);
      lastValue = value;
      count++;
    }

    assertThat(count).isEqualTo(5);
    assertThat(lastValue).isEqualTo(15); // Top 5 descending: 19, 18, 17, 16, 15
    result.close();
  }

  @Test
  void shouldWorkWithWhereClause() {
    database.getSchema().createDocumentType("TestWhereLimitSkip");

    database.transaction(() -> {
      for (int i = 0; i < 50; i++) {
        database.newDocument("TestWhereLimitSkip").set("value", i).save();
      }
    });

    // Filter for even numbers, skip first 5, limit to 10
    final ResultSet result = database.query("sql", "SELECT FROM TestWhereLimitSkip WHERE value % 2 = 0 SKIP 5 LIMIT 10");

    int count = 0;
    while (result.hasNext()) {
      final Result item = result.next();
      final int value = item.getProperty("value");
      assertThat(value % 2).isEqualTo(0); // Should be even
      count++;
    }

    assertThat(count).isEqualTo(10);
    result.close();
  }

  @Test
  void shouldHandleMultiplePagination() {
    database.getSchema().createDocumentType("TestMultiPage");

    database.transaction(() -> {
      for (int i = 0; i < 100; i++) {
        database.newDocument("TestMultiPage").set("id", i).save();
      }
    });

    // Test pagination: page 1, page 2, page 3
    final int pageSize = 10;

    for (int page = 0; page < 3; page++) {
      final int skip = page * pageSize;
      final ResultSet result = database.query("sql", "SELECT FROM TestMultiPage ORDER BY id SKIP " + skip + " LIMIT " + pageSize);

      int count = 0;
      while (result.hasNext()) {
        result.next();
        count++;
      }

      assertThat(count).isEqualTo(pageSize);
      result.close();
    }
  }

  @Test
  void shouldSkipAboveIntRangeSkipsEverything() {
    // Issue #5919 - Site A follow-up: SKIP shares the same intValue() narrowing as LIMIT. A SKIP
    // above Integer.MAX_VALUE used to wrap to a negative int, which SkipExecutionStep's
    // "while (skipped < skipValue)" then evaluates as false, silently returning ALL rows instead
    // of skipping past a result set that can never reach 2^31 rows.
    database.getSchema().createDocumentType("TestSkipOverflow");

    database.transaction(() -> {
      for (int i = 0; i < 5; i++) {
        database.newDocument("TestSkipOverflow").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestSkipOverflow SKIP 2147483648");

    assertThat(result.hasNext()).isFalse();
    result.close();
  }

  @Test
  void shouldHandleLimitOne() {
    database.getSchema().createDocumentType("TestLimitOne");

    database.transaction(() -> {
      for (int i = 0; i < 10; i++) {
        database.newDocument("TestLimitOne").set("value", i).save();
      }
    });

    final ResultSet result = database.query("sql", "SELECT FROM TestLimitOne LIMIT 1");

    assertThat(result.hasNext()).isTrue();
    result.next();
    assertThat(result.hasNext()).isFalse();
    result.close();
  }

  /*
   * Issue #12973: the Postgres wire protocol speaks PostgreSQL, whose row-limiting clause is {@code OFFSET} - and the engine
   * refused it with a parse error, so every paginating client of that protocol failed. {@code OFFSET} is now the alias of
   * {@code SKIP}, the clause ArcadeDB spells it, and the two answer the same rows.
   */
  private void createOffsetData() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE PROPERTY P.id INTEGER");
      for (int i = 0; i < 10; i++)
        database.command("sql", "INSERT INTO P SET id = ?", i);
    });
  }

  // Regression: #12973
  @Test
  void offsetWithLimitSkipsTheRowsTheClauseAsks() {
    createOffsetData();
    assertThat(ids("SELECT id FROM P ORDER BY id LIMIT 3 OFFSET 4")).containsExactly(4, 5, 6);
    // the same clause in ArcadeDB's own spelling, which the alias must not change
    assertThat(ids("SELECT id FROM P ORDER BY id LIMIT 3 SKIP 4")).containsExactly(4, 5, 6);
  }

  // Regression: #12973
  @Test
  void offsetWithoutLimitSkipsTheRowsAndKeepsTheRest() {
    createOffsetData();
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 8")).containsExactly(8, 9);
  }

  // Regression: #12973
  @Test
  void offsetBeforeLimitIsTheSameClause() {
    createOffsetData();
    assertThat(ids("SELECT id FROM P ORDER BY id OFFSET 4 LIMIT 3")).containsExactly(4, 5, 6);
  }

  // Regression: #12973
  @Test
  void offsetAcceptsAParameter() {
    createOffsetData();
    assertThat(ids("SELECT id FROM P ORDER BY id LIMIT 3 OFFSET ?", 4)).containsExactly(4, 5, 6);
  }

  // Regression: #12973
  @Test
  void offsetWorksOnAMatchStatement() {
    createOffsetData();
    assertThat(ids("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 3 LIMIT 2")).containsExactly(3, 4);
  }

  // Regression: #12973
  @Test
  void offsetIsStillAnIdentifier() {
    createOffsetData();
    database.transaction(() -> database.command("sql", "CREATE PROPERTY P.offset STRING"));
    database.transaction(() -> database.command("sql", "UPDATE P SET offset = 'x' WHERE id = 1"));

    assertThat(ids("SELECT id FROM P WHERE offset = 'x'")).containsExactly(1);
  }

  // Regression: #12973
  /**
   * The {@code FACETS} clause is read before the row-limiting one: a facet option must keep being read as the facet's own
   * option and not as the row-limiting clause.
   */
  @Test
  void theFacetsClauseIsReadBeforeTheRowLimitingOne() {
    createOffsetData();
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE H");
      database.command("sql", "CREATE PROPERTY H.ts DATETIME");
      database.command("sql", "INSERT INTO H SET ts = '2024-01-01T00:00:00.000'");
      database.command("sql", "INSERT INTO H SET ts = '2024-01-02T00:00:00.000'");
    });

    try (final ResultSet rs = database.command("sql",
        "SELECT FROM H FACETS h: ts HISTOGRAM CALENDAR '1d' TIMEZONE 'UTC'")) {
      assertThat(rs.hasNext()).isTrue();
    }
  }

  // Regression: #12973
  @Test
  void offsetDirectlyAfterTheFromTargetIsTheRowLimitingClause() {
    createOffsetData();
    assertThat(ids("SELECT id FROM P OFFSET 8")).hasSize(2);
    assertThat(ids("SELECT id FROM P p OFFSET 8")).hasSize(2);
    assertThat(ids("SELECT id FROM P AS p OFFSET 8")).hasSize(2);
    assertThat(ids("SELECT id FROM P WHERE id >= 5 OFFSET 3")).hasSize(2);
  }

  // Regression: #12973
  @Test
  void aHistogramOffsetStaysTheFacetOptionAndARowOffsetAfterItSkipsRows() {
    createOffsetData();
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE H2");
      database.command("sql", "CREATE PROPERTY H2.ts DATETIME");
      for (int i = 1; i <= 5; i++)
        database.command("sql", "INSERT INTO H2 SET ts = '2024-01-0" + i + "T00:00:00.000'");
    });

    // a string literal after a histogram facet is the facet's own OFFSET option, the rows are not skipped
    final int all = count("SELECT FROM H2 FACETS h: ts HISTOGRAM CALENDAR '1d' OFFSET '1h'");
    // a number after it is not a histogram option: it is the row-limiting clause
    final int skipped = count("SELECT FROM H2 FACETS h: ts HISTOGRAM CALENDAR '1d' OFFSET 2");
    final int plain = count("SELECT FROM H2 FACETS h: ts HISTOGRAM CALENDAR '1d'");

    assertThat(all).isEqualTo(plain);
    assertThat(skipped).isEqualTo(plain - 2);
  }

  private int count(final String query) {
    int n = 0;
    try (final ResultSet rs = database.command("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        n++;
      }
    }
    return n;
  }

  private List<Integer> ids(final String query, final Object... params) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = params.length == 0 ? database.command("sql", query) : database.command("sql", query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        ids.add((Integer) row.getProperty("id"));
      }
    }
    return ids;
  }

  /*
   * Issue #13772: the two other row-limiting forms PostgreSQL clients and ORMs emit, {@code LIMIT ALL} and the SQL:2008
   * {@code FETCH { FIRST | NEXT } [n] { ROW | ROWS } ONLY}, were refused by the SQL grammar. {@code LIMIT ALL} is no limit at all,
   * and the {@code FETCH} form is {@code LIMIT n} ({@code n} defaults to 1), combined with {@code OFFSET} / {@code SKIP} in either
   * order.
   */
  private void createFetchFirstData() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE P");
      database.command("sql", "CREATE PROPERTY P.id INTEGER");
      for (int i = 0; i < 10; i++)
        database.command("sql", "INSERT INTO P SET id = ?", i);
    });
  }

  // Regression: #13772
  @Test
  void limitAllReturnsEveryRow() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id LIMIT ALL")).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    assertThat(idsFetchFirst("SELECT id FROM P LIMIT ALL")).hasSize(10);
    assertThat(idsFetchFirst("SELECT FROM P LIMIT ALL")).hasSize(10);
    assertThat(idsFetchFirst("select id from P order by id limit all")).hasSize(10);
  }

  // Regression: #13772
  @Test
  void limitAllCombinesWithOffsetInEitherOrder() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id LIMIT ALL OFFSET 7")).containsExactly(7, 8, 9);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET 7 LIMIT ALL")).containsExactly(7, 8, 9);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id SKIP 7 LIMIT ALL")).containsExactly(7, 8, 9);
  }

  // Regression: #13772
  @Test
  void fetchFirstIsALimit() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH FIRST 2 ROWS ONLY")).containsExactly(0, 1);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH NEXT 2 ROWS ONLY")).containsExactly(0, 1);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH FIRST 3 ROW ONLY")).containsExactly(0, 1, 2);
    assertThat(idsFetchFirst("select id from P order by id fetch next 3 rows only")).containsExactly(0, 1, 2);
    // directly after the FROM target, where FETCH could otherwise be read as an alias
    assertThat(idsFetchFirst("SELECT FROM P FETCH NEXT 2 ROWS ONLY")).hasSize(2);
    assertThat(idsFetchFirst("SELECT FROM P p FETCH FIRST 2 ROWS ONLY")).hasSize(2);
  }

  // Regression: #13772
  @Test
  void fetchFirstWithoutACountIsOneRow() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH FIRST ROW ONLY")).containsExactly(0);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH NEXT ROWS ONLY")).containsExactly(0);
  }

  // Regression: #13772
  @Test
  void fetchFirstCombinesWithOffsetAndSkipInEitherOrder() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET 1 FETCH FIRST 2 ROWS ONLY")).containsExactly(1, 2);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH NEXT 2 ROWS ONLY OFFSET 1")).containsExactly(1, 2);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id SKIP 4 FETCH NEXT 3 ROWS ONLY")).containsExactly(4, 5, 6);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET 9 FETCH FIRST ROW ONLY")).containsExactly(9);
  }

  // Regression: #13772
  @Test
  void offsetTakesTheRowsNoiseWord() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET 2 ROWS FETCH NEXT 2 ROWS ONLY")).containsExactly(2, 3);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET 8 ROW")).containsExactly(8, 9);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id FETCH FIRST 2 ROWS ONLY OFFSET 5 ROWS")).containsExactly(5, 6);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id LIMIT 1 OFFSET 4 ROWS")).containsExactly(4);
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET ? ROWS FETCH FIRST ? ROWS ONLY", 6, 2)).containsExactly(6, 7);
    assertThat(idsFetchFirst("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 7 ROWS FETCH FIRST 2 ROWS ONLY")).containsExactly(7, 8);
  }

  // Regression: #13772
  @Test
  void fetchFirstAcceptsAParameter() {
    createFetchFirstData();
    assertThat(idsFetchFirst("SELECT id FROM P ORDER BY id OFFSET ? FETCH FIRST ? ROWS ONLY", 3, 2)).containsExactly(3, 4);
  }

  // Regression: #13772
  @Test
  void theNewFormsWorkOnAMatchStatement() {
    createFetchFirstData();
    assertThat(idsFetchFirst("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 3 FETCH FIRST 2 ROWS ONLY")).containsExactly(3, 4);
    assertThat(idsFetchFirst("MATCH {type: P, as: p} RETURN p.id AS id ORDER BY id OFFSET 8 LIMIT ALL")).containsExactly(8, 9);
  }

  // Regression: #13772
  @Test
  void theNewFormsWorkOnUpdateAndDelete() {
    createFetchFirstData();
    database.transaction(() -> database.command("sql", "UPDATE P SET tag = 'x' LIMIT ALL"));
    assertThat(idsFetchFirst("SELECT id FROM P WHERE tag = 'x'")).hasSize(10);

    database.transaction(() -> database.command("sql", "UPDATE P SET tag = 'y' FETCH FIRST 3 ROWS ONLY"));
    assertThat(idsFetchFirst("SELECT id FROM P WHERE tag = 'y'")).hasSize(3);

    database.transaction(() -> database.command("sql", "DELETE FROM P WHERE tag = 'y' FETCH FIRST ROW ONLY"));
    assertThat(idsFetchFirst("SELECT id FROM P")).hasSize(9);

    database.transaction(() -> database.command("sql", "DELETE FROM P LIMIT ALL"));
    assertThat(idsFetchFirst("SELECT id FROM P")).isEmpty();
  }

  // Regression: #13772
  @Test
  void theNewKeywordsAreStillIdentifiers() {
    createFetchFirstData();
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
    assertThat(idsFetchFirst("SELECT id FROM P rows WHERE rows.id = 100")).containsExactly(100);
  }

  // Regression: #13772
  @Test
  void fetchWithTiesIsRefused() {
    createFetchFirstData();
    assertThatThrownBy(() -> idsFetchFirst("SELECT id FROM P ORDER BY id FETCH FIRST 2 ROWS WITH TIES"))
        .isInstanceOf(CommandSQLParsingException.class);
  }

  // Regression: #13772
  @Test
  void theFetchFormRendersAsALimit() {
    createFetchFirstData();
    final String rendered = ((DatabaseInternal) database).getStatementCache().get("SELECT id FROM P OFFSET 1 FETCH FIRST 2 ROWS ONLY").toString();
    assertThat(rendered).contains("LIMIT 2").contains("SKIP 1");
    assertThat(((DatabaseInternal) database).getStatementCache().get("SELECT id FROM P LIMIT ALL").toString()).doesNotContain("LIMIT");
  }

  private List<Integer> idsFetchFirst(final String query, final Object... params) {
    final List<Integer> idsFetchFirst = new ArrayList<>();
    try (final ResultSet rs = params.length == 0 ? database.command("sql", query) : database.command("sql", query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        idsFetchFirst.add(row.<Integer>getProperty("id"));
      }
    }
    return idsFetchFirst;
  }
}
