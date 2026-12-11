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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14803: a MATCH that does not use the outer row, after {@code CALL { ... } IN TRANSACTIONS OF n ROWS}, replayed the
 * candidates it scanned for the first outer row to every later one (the snapshot of issue #6602). The rows of a later batch
 * reach the MATCH after that batch committed, so they saw only the first batch's records, with their values as they were then.
 * Each row now sees what the batches have committed when it runs.
 * <p>
 * A batch that CREATEs or DELETEs nodes the MATCH reads is behind the eager barrier of issues #14496 and #14502: every batch runs
 * before the MATCH reads, as in Neo4j, so every row sees the work of all the batches, and the tests of such a batch assert that.
 * The fix of this issue (#14807) was written against a base older than that barrier, where row {@code i} of {@code OF 1 ROW} saw
 * the work of {@code i} batches; the barrier answers more, which the class said then would not be a regression. A batch that
 * only SETs a property is not behind the barrier, and there each row still reads the value its batch committed.
 */
class Issue14803CallInTransactionsThenMatchTest extends TestHelper {

  @Test
  void aMatchAfterEachBatchSeesTheRecordsTheBatchesCommitted() {
    final List<Result> rows = run(
        "UNWIND [1,2,3] AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (x:X) RETURN i, collect(x.id) AS seen");

    assertThat(rows).hasSize(3);
    for (final Result row : rows) {
      final long i = row.<Number>getProperty("i").longValue();
      final List<Long> seen = new ArrayList<>();
      for (final Object id : row.<List<?>>getProperty("seen"))
        seen.add(((Number) id).longValue());
      seen.sort(null);
      assertThat(seen).as("row %s", i).containsExactly(1L, 2L, 3L);
    }

    // Each of the three rows matches the three Y the batches created
    assertThat(run("UNWIND [1,2,3] AS i CALL (i) { CREATE (:Y {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (y:Y) RETURN count(*) AS c")
        .getFirst().<Number>getProperty("c").longValue()).isEqualTo(9L);
  }

  @Test
  void aMatchAfterEachBatchReadsTheValueTheBatchCommitted() {
    run("CREATE (:P {v: 0})");

    final List<Result> rows = run(
        "UNWIND [1,2,3] AS i CALL (i) { MATCH (p:P) SET p.v = i } IN TRANSACTIONS OF 1 ROW MATCH (p:P) RETURN i, p.v AS v");

    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("v").longValue()).isEqualTo(row.<Number>getProperty("i").longValue());
  }

  /** Within one batch the snapshot still holds: a write after the MATCH does not grow what the next row of the batch matches. */
  @Test
  void theRowsOfOneBatchStillDoNotSeeTheWritesMadeAfterTheMatch() {
    run("UNWIND [1,2] AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 2 ROWS MATCH (x:X) CREATE (:X {id: 10 + i})");

    // Each of the two rows matched the two X the batch created, so four were created after the MATCH
    assertThat(run("MATCH (x:X) RETURN count(x) AS c").getFirst().<Number>getProperty("c").longValue()).isEqualTo(6L);
  }

  /**
   * What the clauses after the MATCH wrote for the rows of an earlier batch is not what a batch committed: a MATCH that fed on it
   * at every batch boundary grew with what it had made itself, which is the growth of issue #6602 again. The MATCH is read ahead
   * of the subquery after it by a hundred rows or so, hence the 60 nodes: with fewer rows, nothing is written before the last
   * scan.
   */
  @Test
  void aMatchAfterEachBatchDoesNotSeeTheWritesMadeAfterItForEarlierBatches() {
    run("UNWIND range(1, 60) AS n CREATE (:X {id: 0})");

    // Each row matches the 60 nodes and the 4 the batches created, never the nodes created after the MATCH: 4 * 64 are created
    assertThat(count("""
        UNWIND range(1, 4) AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 1 ROW
        MATCH (x:X) CALL (x) { CREATE (:X {id: 100}) } RETURN count(*) AS c""")).isEqualTo(256L);

    assertThat(count("MATCH (x:X) WHERE x.id < 100 RETURN count(x) AS c")).isEqualTo(64L);
    assertThat(count("MATCH (x:X) WHERE x.id = 100 RETURN count(x) AS c")).isEqualTo(256L);
  }

  /** The rows of every batch see what all the batches committed. */
  @Test
  void theRowsOfEachBatchSeeWhatTheBatchesBeforeThemCommitted() {
    final List<Result> rows = run(
        "UNWIND range(1, 6) AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 2 ROWS MATCH (x:X) RETURN i, count(x) AS c");

    assertThat(rows).hasSize(6);
    for (final Result row : rows) {
      final long i = row.<Number>getProperty("i").longValue();
      assertThat(row.<Number>getProperty("c").longValue()).as("row %s", i).isEqualTo(6L);
    }
  }

  /** A record a batch deleted is not matched by any row: before, the copy scanned for the first row was. */
  @Test
  void aMatchAfterEachBatchDoesNotSeeTheRecordsTheBatchDeleted() {
    run("CREATE (:X {id: 1}), (:X {id: 2}), (:X {id: 3})");

    final List<Result> rows = run(
        "UNWIND [1, 2] AS i CALL (i) { MATCH (d:X {id: i}) DELETE d } IN TRANSACTIONS OF 1 ROW MATCH (x:X) RETURN i, count(x) AS c");

    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(1L);
  }

  /** Only the nodes the pattern can match are added: not the nodes of another label, and never a relationship. */
  @Test
  void aMatchAfterEachBatchSeesOnlyTheNodesOfItsPattern() {
    List<Result> rows = run(
        "UNWIND [1, 2, 3] AS i CALL (i) { CREATE (:A {id: i})-[:R]->(:B {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (a:A) RETURN i, count(a) AS c");
    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(3L);

    // Three A and three B are there already
    rows = run(
        "UNWIND [1, 2, 3] AS i CALL (i) { CREATE (:A {id: i})-[:R]->(:B {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (n) RETURN i, count(n) AS c");
    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(12L);
  }

  /**
   * A MATCH before the CALL is not after its batches: the nodes they create are writes made after the MATCH, which it must not
   * grow from (issue #6602). The MATCH is read ahead of the batches by a hundred rows or so, hence the 60 nodes.
   */
  @Test
  void aMatchBeforeTheCallDoesNotSeeWhatItsBatchesCreate() {
    run("UNWIND range(1, 60) AS n CREATE (:X {id: n})");

    assertThat(count(
        "UNWIND range(1, 3) AS i MATCH (x:X) CALL (i) { CREATE (:X {id: 0}) } IN TRANSACTIONS OF 1 ROW RETURN count(*) AS c"))
        .isEqualTo(180L);
    assertThat(count("MATCH (x:X) RETURN count(x) AS c")).isEqualTo(240L);
  }

  /** The same statement inside a subquery: the MATCH and the CALL before it are steps of the body's own plan. */
  @Test
  void aMatchAfterEachBatchSeesItInsideASubqueryToo() {
    final List<Result> rows = run("""
        CALL {
          UNWIND [1, 2, 3] AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (x:X) RETURN i, count(x) AS c
        }
        RETURN i, c""");

    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(3L);
  }

  /**
   * What the batches committed is not kept in a variable of the statement: a variable that is not set is looked up in the global
   * variables of the database, which any client may write, and a value there under the name the count had broke every such MATCH.
   */
  @Test
  void aGlobalVariableOfTheDatabaseDoesNotReachTheMatch() {
    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.setGlobalVariable("cypherInTransactionsBatchCommits", "not a number");
    try {
      run("CREATE (:P {v: 0}), (:P {v: 0})");
      assertThat(count("UNWIND [1, 2, 3] AS i MATCH (p:P) RETURN count(*) AS c")).isEqualTo(6L);
      assertThat(count(
          "UNWIND [1, 2, 3] AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (x:X) RETURN count(*) AS c"))
          .isEqualTo(9L);
    } finally {
      internal.setGlobalVariable("cypherInTransactionsBatchCommits", null);
    }
  }

  /** What a batch reports to the MATCH: the vertices it created and still holds, not an edge, a document or a deleted vertex. */
  @Test
  void aTransactionAnswersTheVerticesItCreatedAndDidNotDelete() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.getSchema().createDocumentType("D");

    database.begin();
    final MutableVertex first = database.newVertex("V").save();
    final MutableVertex second = database.newVertex("V").save();
    final MutableVertex deleted = database.newVertex("V").save();
    first.newEdge("E", second);
    database.newDocument("D").save();
    deleted.delete();

    final List<RID> created = new ArrayList<>();
    ((DatabaseInternal) database).getTransaction().collectCreatedVertexIds(created);
    database.commit();

    assertThat(created).containsExactly(first.getIdentity(), second.getIdentity());
  }

  private long count(final String cypher) {
    return run(cypher).getFirst().<Number>getProperty("c").longValue();
  }

  private List<Result> run(final String cypher) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }
}
