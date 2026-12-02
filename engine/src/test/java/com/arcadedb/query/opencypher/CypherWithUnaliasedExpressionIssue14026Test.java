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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14026: a WITH item that is not a variable (or a map projection of one) or {@code *} must be aliased, as in Neo4j 5.26.33, where every statement below
 * was run.
 */
class CypherWithUnaliasedExpressionIssue14026Test extends TestHelper {
  @Test
  void anExpressionWithoutAnAliasIsRefused() {
    for (final String tail : new String[] { "WITH n.id RETURN 1 AS x", "WITH n.id + 1 RETURN 1 AS x", "WITH 's1' RETURN 1 AS x", "WITH 1 RETURN 1 AS x",
        "WITH $p RETURN 1 AS x", "WITH count(n) RETURN 1 AS x", "WITH n, n.id RETURN 1 AS x", "WITH DISTINCT n.id RETURN 1 AS x", "WITH [n.id] RETURN 1 AS x",
        "WITH n:WUX RETURN 1 AS x", "WITH n.id ORDER BY n.id RETURN 1 AS x", "WITH [x IN [1] | x] RETURN 1 AS x" })
      assertThatThrownBy(() -> run("MATCH (n:WUX) " + tail)).as(tail).hasMessageContaining("must be aliased");
  }

  @Test
  void aVariableAMapProjectionAStarAndAnAliasedExpressionAreAccepted() {
    for (final String tail : new String[] { "WITH n RETURN 1 AS x", "WITH (n) RETURN 1 AS x", "WITH `n` RETURN 1 AS x", "WITH n {.id} RETURN 1 AS x", "WITH * RETURN 1 AS x",
        "WITH n, n.id AS i RETURN i AS x", "WITH n AS m RETURN 1 AS x", "WITH n.id AS i, count(*) AS c WITH i, c RETURN 1 AS x", "WITH n LIMIT 1 WITH n RETURN 1 AS x" })
      assertThat(run("MATCH (n:WUX) " + tail)).as(tail).isEqualTo(1L);
  }

  private Object run(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of("p", 1))) {
      return rs.hasNext() ? ((Number) rs.next().getProperty("x")).longValue() : null;
    }
  }

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("WUX");
      database.newVertex("WUX").set("id", 1).save();
    });
  }
}
