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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An {@code OFF} view that a commit left STALE keeps no delta of what it missed, so only a scan can bring it up to date. Switching
 * it to {@code SYNCHRONOUS} or {@code ASYNCHRONOUS} registered the new listener and nothing else: the view stayed STALE, unserved,
 * whatever was committed after, until an explicit {@code REBUILD}. The switch now rebuilds a view that is STALE (issue #14343),
 * and only such a view: a READY one has nothing to catch up on.
 */
class GavUpdateModeSwitchTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(strings = { "SYNCHRONOUS", "ASYNCHRONOUS" })
  void switchingAStaleViewToAnIncrementalModeRebuildsIt(final String mode) {
    final GraphAnalyticalView view = createOffViewOverOneEdge();
    final AtomicInteger scans = new AtomicInteger();
    view.setBeforeBuildScanForTest(scans::incrementAndGet);

    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
    assertThat(view.getStatus()).as("an OFF view is STALE after a commit").isEqualTo(GraphAnalyticalView.Status.STALE);

    database.command("sql", "ALTER GRAPH ANALYTICAL VIEW G UPDATE MODE " + mode).close();

    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).as("the switch brings the view up to date").isTrue();
    assertThat(view.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(view.getEdgeCount()).isEqualTo(2);
    assertThat(scans.get()).as("one rebuild brings the STALE view up to date").isEqualTo(1);

    // and from here on it follows the commits, by deltas
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 3)");
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(view.getEdgeCount()).isEqualTo(3);
    assertThat(scans.get()).as("a commit after the switch is merged, not rebuilt").isEqualTo(1);
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:E]->() RETURN count(r) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(3L);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "SYNCHRONOUS", "ASYNCHRONOUS" })
  void switchingAReadyViewToAnIncrementalModeDoesNotRebuildIt(final String mode) {
    final GraphAnalyticalView view = createOffViewOverOneEdge();
    final AtomicInteger scans = new AtomicInteger();
    view.setBeforeBuildScanForTest(scans::incrementAndGet);

    database.command("sql", "ALTER GRAPH ANALYTICAL VIEW G UPDATE MODE " + mode).close();

    assertThat(view.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(scans.get()).as("a READY view is already up to date: the switch must not scan it again").isZero();

    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(view.getEdgeCount()).isEqualTo(2);
    assertThat(scans.get()).isZero();
  }

  private GraphAnalyticalView createOffViewOverOneEdge() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
    database.command("sql", "CREATE PROPERTY V.id INTEGER").close();
    for (int i = 0; i < 4; i++)
      write("INSERT INTO V SET id = " + i);
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 0) TO (SELECT FROM V WHERE id = 1)");
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G").close();
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G");
    assertThat(view.getUpdateMode()).isEqualTo(GraphAnalyticalView.UpdateMode.OFF);
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();
    assertThat(view.getStatus()).isEqualTo(GraphAnalyticalView.Status.READY);
    return view;
  }

  private void write(final String sql) {
    database.begin();
    database.command("sql", sql).close();
    database.commit();
  }
}
