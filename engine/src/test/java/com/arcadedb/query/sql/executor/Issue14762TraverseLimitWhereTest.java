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
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14762: the outer WHERE of {@code SELECT ... FROM (TRAVERSE ... LIMIT n) WHERE cond} was pushed into the TRAVERSE as an
 * emit filter, so the inner LIMIT counted only matching rows. The WHERE must apply to the rows the LIMIT left.
 */
class Issue14762TraverseLimitWhereTest extends TestHelper {

  private RID root;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    // CHAIN 0 -> 1 -> 2 -> 3 -> 4 -> 5
    database.transaction(() -> {
      MutableVertex prev = null;
      for (int i = 0; i < 6; i++) {
        final MutableVertex v = database.newVertex("V").set("id", i, "odd", i % 2).save();
        if (prev == null)
          root = v.getIdentity();
        else
          prev.newEdge("E", v);
        prev = v;
      }
    });
  }

  @Test
  void whereAppliesAfterTheInnerLimit() {
    assertThat(ids("SELECT id FROM (TRAVERSE out() FROM " + root + " LIMIT 3)")).containsExactly(0, 1, 2);
    assertThat(ids("SELECT id FROM (TRAVERSE out() FROM " + root + " LIMIT 3) WHERE odd = 1")).containsExactly(1);
    assertThat(ids("SELECT id FROM (TRAVERSE out() FROM " + root + " LIMIT 4 STRATEGY BREADTH_FIRST) WHERE odd = 0")).containsExactly(0, 2);
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM (TRAVERSE out() FROM " + root + " LIMIT 3) WHERE odd = 1")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(1L);
    }
  }

  @Test
  void whereWithoutLimitStillFilters() {
    assertThat(ids("SELECT id FROM (TRAVERSE out() FROM " + root + ") WHERE odd = 1")).containsExactly(1, 3, 5);
  }

  private List<Integer> ids(final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Integer>getProperty("id"));
    }
    return ids;
  }
}
