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
import com.arcadedb.database.RID;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.Test;

/**
 * Issue #14764: DEPTH_FIRST TRAVERSE returned only one of two parallel lightweight edges (same type, same endpoints). The best-depth map of the walk was keyed
 * by RID, and twin lightweight edges are RID.equals, so the second twin was refused as "no better depth". The visited and emitted sets (EdgeIdentitySet) tell
 * twins apart, so a walk that never reads the best-depth map (BREADTH_FIRST with no MAXDEPTH and no WHILE reading a variable) returned both. A BREADTH_FIRST
 * walk that keeps depths (MAXDEPTH, WHILE $depth) and twins arriving as entry points of a depth-sensitive walk hit the same key. Every strategy, bounded or
 * not, must return both twins; two record-backed parallel edges are the control.
 */
class Issue14764TraverseDepthFirstLightweightTwinsTest extends TestHelper {
  private static final String[] TAILS = { "", " STRATEGY DEPTH_FIRST", " STRATEGY BREADTH_FIRST", " MAXDEPTH 5", " MAXDEPTH 5 STRATEGY DEPTH_FIRST",
      " MAXDEPTH 5 STRATEGY BREADTH_FIRST", " WHILE $depth < 5", " WHILE $depth < 5 STRATEGY DEPTH_FIRST", " WHILE $depth < 5 STRATEGY BREADTH_FIRST" };

  private final RID[] v = new RID[4];

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        v[i] = database.newVertex("V").set("id", i).save().getIdentity();
      // TWO LIGHTWEIGHT TWINS v0 -> v1 AND TWO RECORD-BACKED PARALLEL EDGES v2 -> v3 (THE CONTROL)
      database.command("sql", "CREATE EDGE L FROM " + v[0] + " TO " + v[1]);
      database.command("sql", "CREATE EDGE L FROM " + v[0] + " TO " + v[1]);
      database.command("sql", "CREATE EDGE R FROM " + v[2] + " TO " + v[3]);
      database.command("sql", "CREATE EDGE R FROM " + v[2] + " TO " + v[3]);
    });
  }

  @Test
  void everyStrategyReachesBothParallelEdges() {
    final SoftAssertions softly = new SoftAssertions();
    for (final RID root : new RID[] { v[0], v[2] })
      for (final String tail : TAILS)
        assertEdgesAndVertices(softly, "TRAVERSE outE(), inV() FROM " + root + tail, 2, 2);
    softly.assertAll();
  }

  @Test
  void everyStrategyStartsFromBothParallelEdges() {
    // THE TWINS ARE THE ENTRY POINTS: A DEPTH-SENSITIVE WALK STARTS ONE FROM EACH ROW NOT YET REACHED AT DEPTH 0 (#15109), KEYED LIKE THE HOPS
    final SoftAssertions softly = new SoftAssertions();
    for (final RID root : new RID[] { v[0], v[2] })
      for (final String tail : TAILS)
        assertEdgesAndVertices(softly, "TRAVERSE inV() FROM (SELECT expand(outE()) FROM " + root + ")" + tail, 2, 1);
    softly.assertAll();
  }

  private void assertEdgesAndVertices(final SoftAssertions softly, final String query, final int expectedEdges, final int expectedVertices) {
    int edges = 0;
    int vertices = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        if (row.isEdge())
          edges++;
        else if (row.isVertex())
          vertices++;
      }
    }
    softly.assertThat(edges).as(query + " edges").isEqualTo(expectedEdges);
    softly.assertThat(vertices).as(query + " vertices").isEqualTo(expectedVertices);
  }
}
