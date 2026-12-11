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
package com.arcadedb.query.opencypher.procedures.path;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14162: a {@code labelFilter} with an end-node entry ({@code >X}) beside an allowlist ({@code +Y}) ended the walk at an
 * end node the allowlist does not name. APOC reports the end node and walks on past it: only the denylist and the termination
 * filter stop a walk there.
 * <pre>
 *   (1:X)-[:R]-&gt;(2:X)-[:R]-&gt;(3:X)-[:R]-&gt;(4:Y)-[:R]-&gt;(5:X)-[:R]-&gt;(6:Z)
 * </pre>
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PathLabelFilterEndNodeTest {
  private static final String START = "MATCH (s:X {id: 1}) ";

  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-issue14162-label-filter-end-node");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.transaction(() -> database.command("opencypher", """
        CREATE (n1:X {id: 1}), (n2:X {id: 2}), (n3:X {id: 3}), (n4:Y {id: 4}), (n5:X {id: 5}), (n6:Z {id: 6}),
               (n1)-[:R]->(n2), (n2)-[:R]->(n3), (n3)-[:R]->(n4), (n4)-[:R]->(n5), (n5)-[:R]->(n6)
        """).close());
  }

  @AfterEach
  void teardown() {
    if (database != null)
      database.drop();
  }

  @Test
  void theWalkGoesPastAnEndNodeTheAllowlistDoesNotName() {
    for (final String filter : new String[] { "+Y|>X", "Y|>X", ">X|+Y", ">X|Y" })
      assertThat(expandConfig("{labelFilter: '" + filter + "', minLevel: 1, maxLevel: 5}")).as(filter)
          .containsExactly("1,2", "1,2,3", "1,2,3,4,5");
  }

  @Test
  void aNodeThatIsNeitherAnEndNodeNorAllowedStillStopsTheWalk() {
    // Node 4 (Y) is not an end node and Z does not name it: the walk ends there, so the end node 5 behind it is not reached
    for (final String filter : new String[] { "+Z|>X", ">X|Z" })
      assertThat(expandConfig("{labelFilter: '" + filter + "', minLevel: 1, maxLevel: 5}")).as(filter)
          .containsExactly("1,2", "1,2,3");
  }

  @Test
  void theMinimumLevelIsReachedThroughAnEndNode() {
    assertThat(expandConfig("{labelFilter: '+Y|>X', minLevel: 2, maxLevel: 4}")).containsExactly("1,2,3", "1,2,3,4,5");
  }

  @Test
  void aDeniedOrTerminatingEndNodeStillEndsTheWalk() {
    assertThat(expandConfig("{labelFilter: '+Y|/X', minLevel: 1, maxLevel: 5}")).containsExactly("1,2");
    assertThat(expandConfig("{labelFilter: '+Y|>X|-X', minLevel: 1, maxLevel: 5}")).isEmpty();
  }

  @Test
  void everyProcedureWalksOn() {
    assertThat(rows(START + "CALL path.expand(s, 'R>', '>X|Y', 1, 4) YIELD path RETURN [x IN nodes(path) | x.id] AS ns"))
        .containsExactly("1,2", "1,2,3", "1,2,3,4,5");
    assertThat(rows(START + "CALL path.subgraphNodes(s, {labelFilter: '>X|Y', maxLevel: 4}) YIELD node RETURN [node.id] AS ns"))
        .containsExactlyInAnyOrder("2", "3", "5");
    assertThat(rows(START + "CALL path.spanningTree(s, {labelFilter: '>X|Y', maxLevel: 4}) YIELD path RETURN [x IN nodes(path) | x.id] AS ns"))
        .containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5");
    assertThat(rows(START + "CALL path.subgraphAll(s, {labelFilter: '>X|Y', maxLevel: 4}) YIELD nodes UNWIND nodes AS node RETURN [node.id] AS ns"))
        .containsExactlyInAnyOrder("2", "3", "5");
  }

  private List<String> expandConfig(final String config) {
    return rows(START + "CALL path.expandConfig(s, " + config + ") YIELD path RETURN [x IN nodes(path) | x.id] AS ns");
  }

  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final List<?> ids = rs.next().getProperty("ns");
        final StringBuilder row = new StringBuilder();
        for (final Object id : ids)
          row.append(row.isEmpty() ? "" : ",").append(id);
        rows.add(row.toString());
      }
    }
    return rows;
  }
}
