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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13998: a non-DETACH {@code DELETE n} of a node that still has relationships, followed in the same statement by a
 * later clause that deletes them, deletes the node and the relationships, as on Neo4j 5.26, which checks when the
 * transaction commits. A node still connected when the statement ends keeps failing with {@code DeleteConnectedNode}, and
 * the statement deletes nothing.
 */
class CypherDeleteNodeThenRelsLaterClauseIssue13998Test extends TestHelper {

  @BeforeEach
  void createGraph() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:N {id: 1})-[:R]->(:N {id: 2}), (a)-[:R]->(:N {id: 3})").close());
  }

  private List<Object> ids() {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) RETURN n.id AS id ORDER BY id")) {
      while (rs.hasNext())
        out.add(rs.next().getProperty("id"));
    }
    return out;
  }

  private long relationships() {
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[e]->() RETURN count(e) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private long run(final String statement) {
    final long[] c = { -1 };
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        c[0] = rs.next().<Number>getProperty("c").longValue();
      }
    });
    return c[0];
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (n:N {id: 1})-[e]->() DELETE n DELETE e RETURN count(*) AS c",
      "MATCH (n:N {id: 1})-[e]->() DELETE n WITH e DELETE e RETURN count(*) AS c",
      "MATCH (n:N {id: 1}) OPTIONAL MATCH (n)-[e]-() DELETE n WITH e DELETE e RETURN count(*) AS c",
      "MATCH (n:N {id: 1}) OPTIONAL MATCH (n)-[e]-() WITH n, collect(e) AS es DELETE n FOREACH (q IN es | DELETE q) RETURN size(es) AS c" })
  void nodeWhoseRelationshipsALaterClauseDeletesIsDeleted(final String statement) {
    assertThat(run(statement)).isEqualTo(2L);
    assertThat(ids()).containsExactly(2, 3);
    assertThat(relationships()).isZero();
  }

  @Test
  void nodeDeletedWithItsRelationshipsLeftFailsAsBefore() {
    assertThatThrownBy(() -> run("MATCH (n:N {id: 1})-[e]->() DELETE n RETURN count(*) AS c"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("DeleteConnectedNode");
    assertThat(ids()).containsExactly(1, 2, 3);
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void nodeWhoseRelationshipsALaterClauseDeletesOnlyInPartFails() {
    assertThatThrownBy(() -> run("MATCH (n:N {id: 1})-[e]->(m:N {id: 2}) DELETE n WITH e DELETE e RETURN count(*) AS c"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("DeleteConnectedNode");
    assertThat(ids()).containsExactly(1, 2, 3);
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void nodeWhoseRelationshipsAForeachDeletesOnlyInPartFails() {
    assertThatThrownBy(() -> run(
        "MATCH (n:N {id: 1}) OPTIONAL MATCH (n)-[e]->(:N {id: 2}) WITH n, collect(e) AS es DELETE n FOREACH (q IN es | DELETE q) RETURN size(es) AS c"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("DeleteConnectedNode");
    assertThat(ids()).containsExactly(1, 2, 3);
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void nodeAForeachDeletesBeforeALaterClauseDeletesItsRelationshipsIsDeleted() {
    assertThat(run("MATCH (n:N {id: 1})-[e]->() WITH n, collect(e) AS es FOREACH (x IN [n] | DELETE x) FOREACH (q IN es | DELETE q) RETURN size(es) AS c"))
        .isEqualTo(2L);
    assertThat(ids()).containsExactly(2, 3);
    assertThat(relationships()).isZero();
  }

  @Test
  void clauseAfterTheRelationshipsAreDeletedNoLongerFindsTheNode() {
    final List<Object> seen = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (n:N {id: 1})-[e]->() DELETE n WITH DISTINCT e DELETE e WITH count(*) AS c MATCH (m:N) RETURN m.id AS id ORDER BY id")) {
        while (rs.hasNext())
          seen.add(rs.next().getProperty("id"));
      }
    });
    assertThat(seen).containsExactly(2, 3);
    assertThat(ids()).containsExactly(2, 3);
    assertThat(relationships()).isZero();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (n:N {id: 1}) CALL { WITH n DELETE n } RETURN 1 AS x",
      "MATCH (n:N {id: 1}) CALL (n) { DELETE n } RETURN 1 AS x",
      "MATCH (n:N {id: 1}) DELETE n RETURN 1 AS x UNION MATCH (m:N {id: 2}) RETURN 2 AS x" })
  void nodeANestedPlanDeletesWithItsRelationshipsLeftFails(final String statement) {
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement)) {
        while (rs.hasNext())
          rs.next();
      }
    })).hasMessageContaining("DeleteConnectedNode");
    assertThat(ids()).containsExactly(1, 2, 3);
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void nodeACallBodyDeletesWhoseRelationshipsTheOuterStatementDeletesIsDeleted() {
    assertThat(run("MATCH (n:N {id: 1})-[e]->() CALL { WITH n DELETE n } DELETE e RETURN count(*) AS c")).isEqualTo(2L);
    assertThat(ids()).containsExactly(2, 3);
    assertThat(relationships()).isZero();
  }
}
