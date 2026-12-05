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
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A view switched from REFRESH INCREMENTAL to MANUAL or PERIODIC misses the commits on its source until it is switched back. The
 * ALTER back to INCREMENTAL used to only register the listeners again: the view kept its old rows and said VALID, and a per-record
 * view never caught up on the records changed meanwhile, since its passes only re-read the records a later commit reports.
 */
class MaterializedViewAlterBackToIncrementalTest extends TestHelper {

  private static final String PER_RECORD = "SELECT k, g FROM Src WHERE k > 0";
  private static final String GROUPED    = "SELECT g, count(*) AS c, sum(k) AS s FROM Src GROUP BY g";
  private static final String WHOLE      = "SELECT count(*) AS c, sum(k) AS s FROM Src";

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE Src");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Src SET k = 1, g = 'a'");
      database.command("sql", "INSERT INTO Src SET k = 2, g = 'a'");
    });
  }

  @ParameterizedTest
  @CsvSource({ "MANUAL", "EVERY 1 HOUR" })
  void alterBackToIncrementalAppliesWhatTheViewMissed(final String awayMode) {
    createView("Vp", PER_RECORD);
    createView("Vg", GROUPED);
    createView("Vw", WHOLE);
    assertThat(((MaterializedViewImpl) database.getSchema().getMaterializedView("Vp")).isPerRecord()).isTrue();

    for (final String view : new String[] { "Vp", "Vg", "Vw" })
      database.command("sql", "ALTER MATERIALIZED VIEW " + view + " REFRESH " + awayMode);

    writeWhileNotIncremental();

    for (final String view : new String[] { "Vp", "Vg", "Vw" })
      database.command("sql", "ALTER MATERIALIZED VIEW " + view + " REFRESH INCREMENTAL");

    // Right after the ALTER, before any further commit on the source
    assertSameAsQuery("Vp", PER_RECORD);
    assertSameAsQuery("Vg", GROUPED);
    assertSameAsQuery("Vw", WHOLE);

    // and the per-record view keeps up from there
    database.transaction(() -> database.command("sql", "INSERT INTO Src SET k = 4, g = 'b'"));
    assertSameAsQuery("Vp", PER_RECORD);
    assertSameAsQuery("Vg", GROUPED);
    assertSameAsQuery("Vw", WHOLE);
  }

  @Test
  void alterToTheSameNonIncrementalModeDoesNotRefresh() {
    database.command("sql", "CREATE MATERIALIZED VIEW Vm AS " + PER_RECORD + " REFRESH MANUAL");
    final List<String> before = rows("SELECT k, g FROM Vm");

    writeWhileNotIncremental();
    database.command("sql", "ALTER MATERIALIZED VIEW Vm REFRESH MANUAL");

    assertThat(rows("SELECT k, g FROM Vm")).isEqualTo(before);
  }

  @Test
  void alterOfAnIncrementalViewToIncrementalRunsNoPass() {
    createView("Vp", PER_RECORD);

    database.command("sql", "ALTER MATERIALIZED VIEW Vp REFRESH INCREMENTAL");

    // The ALTER registers a new instance, whose counter starts at zero: a pass of the ALTER would count one
    assertThat(((MaterializedViewImpl) database.getSchema().getMaterializedView("Vp")).getRefreshCount()).isZero();
    assertSameAsQuery("Vp", PER_RECORD);
  }

  @Test
  void alterBackToIncrementalCountsOnePass() {
    createView("Vp", PER_RECORD);
    database.command("sql", "ALTER MATERIALIZED VIEW Vp REFRESH MANUAL");

    database.command("sql", "ALTER MATERIALIZED VIEW Vp REFRESH INCREMENTAL");

    assertThat(((MaterializedViewImpl) database.getSchema().getMaterializedView("Vp")).getRefreshCount()).isEqualTo(1L);
  }

  @Test
  void failedCatchUpPassIsReportedAndLeavesTheViewOwingAPass() {
    createView("Vp", PER_RECORD);
    database.command("sql", "ALTER MATERIALIZED VIEW Vp REFRESH MANUAL");
    writeWhileNotIncremental();

    final DocumentType backing = database.getSchema().getType("Vp");
    final BeforeRecordCreateListener boom = record -> {
      throw new IllegalStateException("simulated failure of the catch-up pass");
    };
    backing.getEvents().registerListener(boom);
    try {
      assertThatThrownBy(() -> database.command("sql", "ALTER MATERIALIZED VIEW Vp REFRESH INCREMENTAL"))
          .hasMessageContaining("was switched to REFRESH INCREMENTAL, but the full pass that applies the changes made meanwhile failed")
          .hasStackTraceContaining("simulated failure of the catch-up pass");
    } finally {
      backing.getEvents().unregisterListener(boom);
    }
    final MaterializedView view = database.getSchema().getMaterializedView("Vp");
    assertThat(view.getRefreshMode()).isEqualTo(MaterializedViewRefreshMode.INCREMENTAL);
    assertThat(view.getStatus()).isEqualTo(MaterializedViewStatus.ERROR.name());

    database.command("sql", "REFRESH MATERIALIZED VIEW Vp");
    assertSameAsQuery("Vp", PER_RECORD);
  }

  private void writeWhileNotIncremental() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Src SET k = 3, g = 'b'");
      database.command("sql", "UPDATE Src SET k = 20 WHERE k = 2");
      database.command("sql", "DELETE FROM Src WHERE k = 1");
    });
  }

  private void createView(final String name, final String query) {
    database.command("sql", "CREATE MATERIALIZED VIEW " + name + " AS " + query + " REFRESH INCREMENTAL");
  }

  private void assertSameAsQuery(final String view, final String query) {
    final String columns = query.equals(PER_RECORD) ? "k, g" : query.equals(GROUPED) ? "g, c, s" : "c, s";
    assertThat(rows("SELECT " + columns + " FROM " + view)).as(view).containsExactlyInAnyOrderElementsOf(rows(query));
    assertThat(database.getSchema().getMaterializedView(view).getStatus()).as(view).isEqualTo(MaterializedViewStatus.VALID.name());
  }

  private List<String> rows(final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        rows.add(rs.next().toMap().toString());
    }
    return rows;
  }
}
