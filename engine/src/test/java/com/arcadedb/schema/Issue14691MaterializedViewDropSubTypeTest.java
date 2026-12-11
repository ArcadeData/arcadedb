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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14691: {@code DROP TYPE} of a sub type of the source type of a REFRESH INCREMENTAL view takes the rows of the dropped
 * records out of the view, as {@code ALTER TYPE ... SUPERTYPE -} does since #12031. The records of the sub types of the dropped
 * type stay, because the drop links those sub types to its super type.
 */
class Issue14691MaterializedViewDropSubTypeTest extends TestHelper {

  /** The steps of the issue, for a per-record view, a whole-view one (ORDER BY) and a count. */
  @ParameterizedTest
  @ValueSource(strings = { "SELECT k FROM P", "SELECT k FROM P ORDER BY k" })
  void droppedSubTypeLeavesTheView(final String query) {
    createHierarchy();
    database.command("sql", "CREATE MATERIALIZED VIEW M AS " + query + " REFRESH INCREMENTAL");
    assertViewMatchesQuery("M", List.of(1, 2, 3));

    database.command("sql", "DROP TYPE C");
    assertViewMatchesQuery("M", List.of(1, 3));

    write("INSERT INTO P SET k = 4");
    assertViewMatchesQuery("M", List.of(1, 3, 4));
  }

  @Test
  void countViewFollowsTheDrop() {
    createHierarchy();
    database.command("sql", "CREATE MATERIALIZED VIEW N AS SELECT count(*) AS c FROM P REFRESH INCREMENTAL");

    database.command("sql", "DROP TYPE C");

    try (final ResultSet rs = database.query("sql", "SELECT c FROM N")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(2L);
    }
    assertThat(database.getSchema().getMaterializedView("N").getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
  }

  /** A view over a view: the view over the source refreshes, and its commit reaches the view over it. */
  @Test
  void viewOverTheViewFollowsTheDrop() {
    createHierarchy();
    database.command("sql", "CREATE MATERIALIZED VIEW M AS SELECT k FROM P REFRESH INCREMENTAL");
    database.command("sql", "CREATE MATERIALIZED VIEW MM AS SELECT count(*) AS c FROM M REFRESH INCREMENTAL");

    database.command("sql", "DROP TYPE C");

    assertViewMatchesQuery("M", List.of(1, 3));
    try (final ResultSet rs = database.query("sql", "SELECT c FROM MM")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(2L);
    }
  }

  /** A sub type without records of its own changes no row, so the drop refreshes no view. */
  @Test
  void dropOfAnEmptySubTypeRefreshesNothing() {
    createHierarchy();
    database.command("sql", "CREATE DOCUMENT TYPE E EXTENDS P");
    database.command("sql", "CREATE MATERIALIZED VIEW M AS SELECT k FROM P REFRESH INCREMENTAL");
    final long refreshes = database.getSchema().getMaterializedView("M").getRefreshCount();

    database.command("sql", "DROP TYPE E");

    assertThat(database.getSchema().getMaterializedView("M").getRefreshCount()).isEqualTo(refreshes);
    assertViewMatchesQuery("M", List.of(1, 2, 3));
  }

  /**
   * The drop runs in a REPEATABLE_READ transaction that read C while it was empty, and another transaction then committed a record
   * of C. The drop deletes that record, so the view has to lose its row: whether C has records is a question about what the drop
   * deletes, not about the snapshot of the caller, whose pinned page of C does not show the record.
   */
  @Test
  void dropInARepeatableReadTransactionThatReadTheTypeEmpty() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P BUCKETS 1");
    write("INSERT INTO P SET k = 1");
    // A page of C exists but holds no live record, so the scan below pins it
    write("INSERT INTO C SET k = 0");
    write("DELETE FROM C");
    database.command("sql", "CREATE MATERIALIZED VIEW M AS SELECT k FROM P REFRESH INCREMENTAL");

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      try (final ResultSet rs = database.query("sql", "SELECT FROM C")) {
        assertThat(rs.hasNext()).isFalse();
      }

      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread writer = new Thread(() -> {
        try {
          write("INSERT INTO C SET k = 2");
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writer.start();
      writer.join();
      assertThat(failure.get()).isNull();

      database.command("sql", "DROP TYPE C");
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertViewMatchesQuery("M", List.of(1));
  }

  /** P <- C <- D: the records of D stay in P and in the view; only those of C go. */
  private void createHierarchy() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.command("sql", "CREATE DOCUMENT TYPE C EXTENDS P");
    database.command("sql", "CREATE DOCUMENT TYPE D EXTENDS C");
    write("INSERT INTO P SET k = 1");
    write("INSERT INTO C SET k = 2");
    write("INSERT INTO D SET k = 3");
  }

  private void write(final String statement) {
    database.transaction(() -> database.command("sql", statement));
  }

  private void assertViewMatchesQuery(final String view, final List<Integer> expected) {
    assertThat(sortedKeys("SELECT k FROM P")).isEqualTo(expected);
    assertThat(sortedKeys("SELECT k FROM " + view)).as("rows of view %s", view).isEqualTo(expected);
    assertThat(database.getSchema().getMaterializedView(view).getStatus()).isEqualTo(MaterializedViewStatus.VALID.name());
  }

  private List<Integer> sortedKeys(final String query) {
    final List<Integer> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        keys.add(rs.next().<Number>getProperty("k").intValue());
    }
    keys.sort(null);
    return keys;
  }
}
