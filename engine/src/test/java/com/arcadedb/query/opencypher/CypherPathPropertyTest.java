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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.InvalidPropertyTypeException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Path values written to a property in openCypher: every write clause refuses one, as Neo4j does, while the scalars and
 * lists derived from a path still store.
 * <p>
 * Regression tests for issue #15012: a path value written to a property answered success, but the record serializer
 * has no type for a path, so the property was dropped (or stored as null inside a list) and a MERGE on it never
 * matched. A path is now refused like a map, with the same InvalidPropertyType message.
 */
class CypherPathPropertyTest {
  private static final String MATCH_PATH = "MATCH p = (:A {name: 'a'})-[:R]->() ";

  private Database database;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/testcypher-15012").create();
    database.transaction(() -> database.command("opencypher", "CREATE (:A {name: 'a'})-[:R]->(:A {name: 'b'})"));
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
      database = null;
    }
  }

  @Test
  void createRefusesAPathProperty() {
    assertRefused(MATCH_PATH + "CREATE (n:N {v: p})", false);
  }

  @Test
  void setRefusesAPathProperty() {
    assertRefused(MATCH_PATH + "CREATE (n:N) SET n.v = p", false);
  }

  @Test
  void setPlusEqualsRefusesAPathProperty() {
    assertRefused(MATCH_PATH + "CREATE (n:N) SET n += {v: p}", false);
  }

  @Test
  void setReplaceMapRefusesAPathProperty() {
    assertRefused(MATCH_PATH + "CREATE (n:N) SET n = {v: p}", false);
  }

  @Test
  void pathSmuggledIntoAPointShapedMapIsRefused() {
    assertRefused(MATCH_PATH + "CREATE (n:N {v: {x: 1, y: 2, crs: 'cartesian', extra: p}})", false);
  }

  @Test
  void shortestPathIsRefused() {
    assertRefused("MATCH p = shortestPath((:A {name: 'a'})-[:R*]->(:A {name: 'b'})) CREATE (n:N {v: p})", false);
  }

  @Test
  void apocMergeNodeRefusesAPathProperty() {
    assertRefusedByProcedure(MATCH_PATH + "CALL apoc.merge.node(['N'], {v: p}) YIELD node RETURN node");
  }

  @Test
  void apocMergeRelationshipRefusesAPathProperty() {
    assertRefusedByProcedure(MATCH_PATH + "MATCH (a:A {name: 'a'}), (b:A {name: 'b'}) "
        + "CALL apoc.merge.relationship(a, 'S', {}, {v: p}, b) YIELD rel RETURN rel");
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[s:S]->() RETURN count(s) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
    }
  }

  @Test
  void mergeRefusesAPathProperty() {
    assertRefused(MATCH_PATH + "MERGE (n:N {v: p})", false);
  }

  @Test
  void relationshipRefusesAPathProperty() {
    assertRefused(MATCH_PATH + "CREATE (:N)-[:S {v: p}]->(:N)", false);
  }

  @Test
  void listHoldingAPathIsRefused() {
    assertRefused(MATCH_PATH + "CREATE (n:N {v: [p, 1]})", true);
  }

  @Test
  void nestedListHoldingAPathIsRefused() {
    assertRefused(MATCH_PATH + "CREATE (n:N) SET n.v = [[p]]", true);
  }

  @Test
  void algoPathIsRefused() {
    assertRefused("MATCH (a:A {name: 'a'}), (b:A {name: 'b'}) CALL algo.dijkstra(a, b, 'R', 'w') YIELD path "
        + "CREATE (n:N {v: path})", false);
  }

  @Test
  void pathFunctionsStillStore() {
    database.transaction(() -> database.command("opencypher", MATCH_PATH + "CREATE (n:N {len: length(p), ids: [x IN nodes(p) | x.name]})"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) RETURN n.len AS len, n.ids AS ids")) {
      final var row = rs.next();
      assertThat(row.<Number>getProperty("len").intValue()).isEqualTo(1);
      assertThat(row.<List<String>>getProperty("ids")).containsExactly("a", "b");
    }
  }

  private void assertRefused(final String query, final boolean insideList) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query)))
        .isInstanceOf(InvalidPropertyTypeException.class)
        .hasMessageContaining("Property values can only be of primitive types or arrays thereof")
        .hasMessageContaining("Encountered a path" + (insideList ? " inside the list" : " assigned to"))
        .hasMessageContaining("'v'");
    assertNoNodeWritten();
  }

  /** A procedure wraps what it throws in a CommandExecutionException; the refusal is its cause. */
  private void assertRefusedByProcedure(final String query) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query)))
        .isInstanceOf(CommandExecutionException.class)
        .hasCauseInstanceOf(InvalidPropertyTypeException.class)
        .hasMessageContaining("Encountered a path assigned to property 'v'");
    assertNoNodeWritten();
  }

  private void assertNoNodeWritten() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) RETURN count(n) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
    }
  }
}
