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
package com.arcadedb.graph;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * An openCypher label write (SET n:L, REMOVE n:L) and SQL MOVE VERTEX rewrite the vertex as a delete of the original
 * and a create of a copy. A trigger that refuses either step must fail the statement and leave the vertex as it was: a refused
 * create used to lose the vertex (or fail with a NullPointerException when it had edges), a refused delete used to duplicate it.
 */
class LabelWriteVetoTest extends TestHelper {

  // Regression: #14975
  @Test
  void cypherSetLabelRefusedCreateKeepsTheVertex() {
    schema(false);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a:B RETURN a"));
    assertUnchanged("A", false);
  }

  // Regression: #14975
  @Test
  void cypherSetLabelRefusedCreateKeepsTheVertexAndItsEdges() {
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a:B RETURN a.x AS x"));
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void cypherSetLabelRefusedDeleteDoesNotDuplicateTheVertex() {
    schema(true);
    database.command("sql", "CREATE TRIGGER keep_a BEFORE DELETE ON TYPE A EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a:B RETURN a"));
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void cypherRemoveLabelRefusedCreateKeepsTheVertex() {
    schema(true);
    database.transaction(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a:B"));
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE A EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("opencypher", "MATCH (a:B {x: -1}) REMOVE a:B RETURN a"));
    assertUnchanged("A~B", true);
  }

  // Regression: #14975
  @Test
  void cypherRemoveLabelRefusedDeleteDoesNotDuplicateTheVertex() {
    schema(true);
    database.transaction(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a:B"));
    database.command("sql", "CREATE TRIGGER keep_ab BEFORE DELETE ON TYPE `A~B` EXECUTE SQL 'SELECT false AS ok'");

    assertVetoed(() -> database.command("opencypher", "MATCH (a:B {x: -1}) REMOVE a:B RETURN a"));
    assertUnchanged("A~B", true);
  }

  // Regression: #14975
  @Test
  void moveVertexRefusedCreateKeepsTheVertex() {
    schema(false);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO TYPE:B"));
    assertUnchanged("A", false);
  }

  // Regression: #14975
  @Test
  void moveVertexRefusedCreateKeepsTheVertexAndItsEdges() {
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO TYPE:B"));
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void moveVertexRefusedDeleteDoesNotDuplicateTheVertex() {
    schema(true);
    database.command("sql", "CREATE TRIGGER keep_a BEFORE DELETE ON TYPE A EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO TYPE:B"));
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void moveVertexWithSetRefusedCreateKeepsTheVertex() {
    // MOVE VERTEX ... SET saves the record the statement built for the target type (#14552): that create is refused too
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    assertVetoed(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO TYPE:B SET y = 1"));
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void moveVertexWithSetAcceptedByTheTriggerStillMovesTheVertex() {
    // The trigger judges the values the statement gave the moved vertex, not the ones of the original
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    database.transaction(() -> drain(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO TYPE:B SET x = 1")));
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:B)-[:E]->(b) RETURN a.x AS x, b.x AS y")) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("x").longValue()).isEqualTo(1L);
      assertThat(row.<Number>getProperty("y").longValue()).isEqualTo(5L);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  // Regression: #14975
  @Test
  void moveVertexToBucketRefusedCreateKeepsTheVertex() {
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");
    final String bucketOfB = database.getSchema().getType("B").getBuckets(false).getFirst().getName();

    assertVetoed(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO BUCKET:" + bucketOfB));
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void moveToBucketRefusedDeleteDoesNotDuplicateTheVertex() {
    schema(true);
    database.command("sql", "CREATE TRIGGER keep_a BEFORE DELETE ON TYPE A EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");
    final String bucketOfB = database.getSchema().getType("B").getBuckets(false).getFirst().getName();
    final Vertex vertex = database.query("sql", "SELECT FROM A WHERE x = -1").next().getVertex().orElseThrow();

    // No transaction is open: the move opens and rolls back its own
    final Throwable thrown = catchThrowable(() -> vertex.moveToBucket(bucketOfB));
    assertThat(thrown).isInstanceOf(RecordVetoedException.class);
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void moveToTypeRefusedCreateKeepsTheVertex() {
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");
    final Vertex vertex = database.query("sql", "SELECT FROM A WHERE x = -1").next().getVertex().orElseThrow();

    // No transaction is open: the move opens and rolls back its own
    final Throwable thrown = catchThrowable(() -> vertex.moveToType("B"));
    assertThat(thrown).isInstanceOf(RecordVetoedException.class);
    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void aRefusedRewriteInsideTheCallersTransactionLeavesNothingBehindAtCommit() {
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    // As an HTTP session does: the statements fail, the transaction goes on and commits
    database.begin();
    assertVetoed(catchThrowable(() -> drain(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a:B RETURN a"))));
    assertVetoed(catchThrowable(() -> drain(() -> database.command("sql", "MOVE VERTEX (SELECT FROM A WHERE x = -1) TO TYPE:B"))));
    database.commit();

    assertUnchanged("A", true);
  }

  // Regression: #14975
  @Test
  void anAcceptedLabelWriteStillMovesTheVertex() {
    schema(true);
    database.command("sql", "CREATE TRIGGER only_positive BEFORE CREATE ON TYPE B EXECUTE SQL 'SELECT ($record.x >= 0) AS ok'");

    database.transaction(() -> database.command("opencypher", "MATCH (a:A {x: -1}) SET a.x = 1, a:B"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:B)-[:E]->(b) RETURN a.x AS x, b.x AS y")) {
      final Result row = rs.next();
      assertThat(row.<Number>getProperty("x").longValue()).isEqualTo(1L);
      assertThat(row.<Number>getProperty("y").longValue()).isEqualTo(5L);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * A vertex {@code (:A {x: -1})}, with an edge {@code -[:E]->(:A {x: 5})} when asked. The triggers are created afterwards.
   */
  private void schema(final boolean withEdge) {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE EDGE TYPE E");
    database.transaction(() -> database.command("opencypher", withEdge ? "CREATE (:A {x: -1})-[:E]->(:A {x: 5})" : "CREATE (:A {x: -1})"));
  }

  private void assertVetoed(final Supplier<ResultSet> statement) {
    final Throwable thrown = catchThrowable(() -> database.transaction(() -> drain(statement)));
    assertVetoed(thrown);
  }

  private static void assertVetoed(final Throwable thrown) {
    boolean vetoed = false;
    for (Throwable t = thrown; t != null; t = t.getCause())
      if (t instanceof RecordVetoedException)
        vetoed = true;
    assertThat(vetoed).as("refused with RecordVetoedException, got %s", thrown).isTrue();
  }

  private static void drain(final Supplier<ResultSet> statement) {
    try (final ResultSet rs = statement.get()) {
      while (rs.hasNext())
        rs.next();
    }
  }

  /**
   * The vertex {@code x = -1} is still one vertex of {@code typeName}, and still has its one edge when it had one.
   */
  private void assertUnchanged(final String typeName, final boolean withEdge) {
    final List<String> types = new ArrayList<>();
    // A is a supertype of A~B, so the original and a copy under either type are both listed
    try (final ResultSet rs = database.query("sql", "SELECT @type AS t FROM A WHERE x = -1")) {
      while (rs.hasNext())
        types.add(rs.next().getProperty("t"));
    }
    assertThat(types).containsExactly(typeName);
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) RETURN count(n) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(withEdge ? 2L : 1L);
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (a {x: -1})-[:E]->(b {x: 5}) RETURN count(*) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(withEdge ? 1L : 0L);
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r]->() RETURN count(r) AS c")) {
      assertThat(rs.next().<Long>getProperty("c")).isEqualTo(withEdge ? 1L : 0L);
    }
  }
}
