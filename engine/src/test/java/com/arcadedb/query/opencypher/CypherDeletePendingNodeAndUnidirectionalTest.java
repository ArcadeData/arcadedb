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
import com.arcadedb.query.opencypher.executor.DeletedEntityMarker;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node a non-DETACH DELETE leaves pending (it still has a relationship when its row is processed) and an incoming
 * relationship of a unidirectional type, which the node does not store: what the statement deletes, refuses and reads back.
 * Expected values are what Neo4j 5.26 answers for the same graph and statement; the unidirectional type has no Neo4j
 * counterpart and follows the ordinary relationship.
 */
class CypherDeletePendingNodeAndUnidirectionalTest extends TestHelper {

  /** (1)-[:R]->(2)<-[:R]-(3): node 2 is freed only by the second row, which does not delete it. */
  private static final String FREED_BY_A_LATER_ROW = """
      MATCH (x:N)-[r]->(y:N)
      WITH x, r, y, CASE WHEN x.id = 1 THEN y ELSE null END AS t ORDER BY x.id
      DELETE r, t""";

  private void createSharedTarget() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:N {id: 1})-[:R]->(b:N {id: 2}), (c:N {id: 3})-[:R]->(b)").close());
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

  @Test
  void nodeFreedByALaterRowThatDoesNotDeleteItIsDeletedWhenEveryRowIsProcessed() {
    createSharedTarget();
    final List<Object> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", FREED_BY_A_LATER_ROW + " RETURN x.id AS x ORDER BY x")) {
        while (rs.hasNext())
          rows.add(rs.next().getProperty("x"));
      }
    });
    assertThat(rows).containsExactly(1, 3);
    assertThat(ids()).containsExactly(1, 3);
    assertThat(relationships()).isZero();
  }

  @Test
  void rowServedAfterThePendingNodeIsDeletedHoldsItAsDeleted() {
    createSharedTarget();
    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", FREED_BY_A_LATER_ROW + " RETURN x.id AS x, [t] AS held ORDER BY x")) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
    });
    assertThat(rows).hasSize(2);
    // the row that deleted it holds the deleted node, not a live one with its old properties
    final List<?> held = rows.getFirst().getProperty("held");
    assertThat(held).hasSize(1);
    assertThat(held.getFirst()).isInstanceOf(DeletedEntityMarker.class);
    final List<Object> heldByTheOtherRow = rows.get(1).getProperty("held");
    assertThat(heldByTheOtherRow).hasSize(1);
    assertThat(heldByTheOtherRow.getFirst()).isNull();
  }

  @Test
  void readingAPropertyOfTheNodeAfterTheFlushFailsAndDeletesNothing() {
    createSharedTarget();
    // Neo4j: Neo.ClientError.Statement.EntityNotFound, node with id has been deleted in this transaction
    assertThatThrownBy(() -> database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", FREED_BY_A_LATER_ROW + " RETURN y.id AS y")) {
        while (rs.hasNext())
          rs.next();
      }
    })).hasMessageContaining("deleted");
    assertThat(ids()).containsExactly(1, 2, 3);
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void nonDetachDeleteOfANodeWhoseOnlyRelationshipIsAnIncomingUnidirectionalOneFails() {
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1})-[:U]->(:N {id: 2})").close());

    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 2}) DELETE n").close()))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("DeleteConnectedNode");
    assertThat(ids()).containsExactly(1, 2);
    assertThat(relationships()).isEqualTo(1L);

    database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 2}) DETACH DELETE n").close());
    assertThat(ids()).containsExactly(1);
    assertThat(relationships()).isZero();
  }

  @Test
  void deletingTheUnidirectionalRelationshipFirstInTheSameStatementFreesTheNode() {
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1})-[:U]->(:N {id: 2})").close());

    database.transaction(() -> database.command("opencypher", "MATCH (:N {id: 1})-[r:U]->(n:N {id: 2}) DELETE r, n").close());
    assertThat(ids()).containsExactly(1);
    assertThat(relationships()).isZero();
  }
}
