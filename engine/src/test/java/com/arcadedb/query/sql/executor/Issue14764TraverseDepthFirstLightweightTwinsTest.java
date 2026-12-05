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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14764: DEPTH_FIRST TRAVERSE returned only one of two parallel lightweight edges (same type, same endpoints). Its best-depth map was keyed by RID, and
 * twin lightweight edges are RID.equals, so the second twin was refused as "no better depth". BREADTH_FIRST, which dedups through EdgeIdentitySet, returned
 * both. Every strategy, with and without MAXDEPTH (which keeps the depth relaxation on), must return both twins.
 */
class Issue14764TraverseDepthFirstLightweightTwinsTest extends TestHelper {

  @Test
  void everyStrategyReturnsBothLightweightTwins() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.command("sql", "CREATE EDGE TYPE R");
    final RID[] v = new RID[4];
    database.transaction(() -> {
      for (int i = 0; i < 4; i++)
        v[i] = database.newVertex("V").set("id", i).save().getIdentity();
      database.command("sql", "CREATE EDGE L FROM " + v[0] + " TO " + v[1]);
      database.command("sql", "CREATE EDGE L FROM " + v[0] + " TO " + v[1]);
      database.command("sql", "CREATE EDGE R FROM " + v[2] + " TO " + v[3]);
      database.command("sql", "CREATE EDGE R FROM " + v[2] + " TO " + v[3]);
    });

    for (final RID root : new RID[] { v[0], v[2] })
      for (final String tail : new String[] { "", " STRATEGY DEPTH_FIRST", " STRATEGY BREADTH_FIRST", " MAXDEPTH 5 STRATEGY DEPTH_FIRST",
          " WHILE $depth < 5 STRATEGY DEPTH_FIRST" }) {
        int edges = 0;
        int vertices = 0;
        try (final ResultSet rs = database.query("sql", "TRAVERSE outE(), inV() FROM " + root + tail)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            if (row.isEdge())
              edges++;
            else if (row.isVertex())
              vertices++;
          }
        }
        assertThat(edges).as(root + tail).isEqualTo(2);
        assertThat(vertices).as(root + tail).isEqualTo(2);
      }
  }
}
