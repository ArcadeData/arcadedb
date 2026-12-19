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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DeleteExecutionStepTest extends TestHelper {

  @Test
  void shouldDeleteSingleRecord() {
    database.getSchema().createDocumentType("Customer");

    database.transaction(() -> {
      database.newDocument("Customer").set("name", "Alice").set("age", 30).save();
      database.newDocument("Customer").set("name", "Bob").set("age", 25).save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Customer WHERE name = 'Alice'"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Customer");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteMultipleRecords() {
    database.getSchema().createDocumentType("Product");

    database.transaction(() -> {
      database.newDocument("Product").set("category", "Electronics").set("price", 100).save();
      database.newDocument("Product").set("category", "Electronics").set("price", 200).save();
      database.newDocument("Product").set("category", "Books").set("price", 50).save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Product WHERE category = 'Electronics'"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Product");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteWithWhereClause() {
    database.getSchema().createDocumentType("Task");

    database.transaction(() -> {
      database.newDocument("Task").set("title", "Task1").set("priority", 1).save();
      database.newDocument("Task").set("title", "Task2").set("priority", 2).save();
      database.newDocument("Task").set("title", "Task3").set("priority", 3).save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Task WHERE priority > 1"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Task");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteWithComplexCondition() {
    database.getSchema().createDocumentType("Order");

    database.transaction(() -> {
      database.newDocument("Order").set("customer", "A").set("amount", 100).set("status", "pending").save();
      database.newDocument("Order").set("customer", "B").set("amount", 200).set("status", "completed").save();
      database.newDocument("Order").set("customer", "C").set("amount", 150).set("status", "pending").save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Order WHERE amount < 180 AND status = 'pending'"));

    // Should delete orders with amount < 180 AND status = pending
    // This deletes: A (100, pending) and C (150, pending)
    // Remaining: B (200, completed)
    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Order");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteAllRecordsWhenNoWhere() {
    database.getSchema().createDocumentType("Temp");

    database.transaction(() -> {
      database.newDocument("Temp").set("data", "value1").save();
      database.newDocument("Temp").set("data", "value2").save();
      database.newDocument("Temp").set("data", "value3").save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Temp"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Temp");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(0);
    result.close();
  }

  @Test
  void shouldDeleteBasedOnNumericComparison() {
    database.getSchema().createDocumentType("Score");

    database.transaction(() -> {
      database.newDocument("Score").set("player", "Alice").set("points", 100).save();
      database.newDocument("Score").set("player", "Bob").set("points", 50).save();
      database.newDocument("Score").set("player", "Charlie").set("points", 75).save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Score WHERE points < 80"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Score");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteBasedOnStringMatch() {
    database.getSchema().createDocumentType("User");

    database.transaction(() -> {
      database.newDocument("User").set("name", "Alice").set("role", "admin").save();
      database.newDocument("User").set("name", "Bob").set("role", "user").save();
      database.newDocument("User").set("name", "Charlie").set("role", "user").save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM User WHERE role = 'user'"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM User");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteBasedOnBooleanField() {
    database.getSchema().createDocumentType("Account");

    database.transaction(() -> {
      database.newDocument("Account").set("username", "user1").set("active", true).save();
      database.newDocument("Account").set("username", "user2").set("active", false).save();
      database.newDocument("Account").set("username", "user3").set("active", false).save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Account WHERE active = false"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Account");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(1);
    result.close();
  }

  @Test
  void shouldDeleteNoneWhenNoMatch() {
    database.getSchema().createDocumentType("Document");

    database.transaction(() -> {
      database.newDocument("Document").set("name", "Doc1").save();
      database.newDocument("Document").set("name", "Doc2").save();
    });

    database.transaction(() ->
      database.command("sql", "DELETE FROM Document WHERE name = 'NonExistent'"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Document");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(2);
    result.close();
  }

  @Test
  void shouldDeleteFromEmptyType() {
    database.getSchema().createDocumentType("Empty");

    database.transaction(() ->
      database.command("sql", "DELETE FROM Empty WHERE name = 'test'"));

    final ResultSet result = database.query("sql", "SELECT count(*) as total FROM Empty");
    assertThat(result.hasNext()).isTrue();
    assertThat(result.next().<Number>getProperty("total").longValue()).isEqualTo(0);
    result.close();
  }

  // Issue #3813: DELETE WHERE @rid = (INSERT INTO Doc RETURN @rid).@rid[0] resolves the INSERT subquery to a RID for comparison
  @Test
  void deleteWhereRidEqualsSubqueryExpression() {
    database.getSchema().createDocumentType("Doc");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET a = 1");
      final long countBefore = database.countType("Doc", true);

      final ResultSet result = database.command("sql",
          "DELETE FROM Doc WHERE @rid = (INSERT INTO Doc RETURN @rid).@rid[0]");
      assertThat(result.hasNext()).isTrue();
      assertThat((long) result.next().getProperty("count")).isEqualTo(1L);

      // Count should be same as before (inserted 1 then deleted the new one)
      assertThat(database.countType("Doc", true)).isEqualTo(countBefore);
    });
  }

  /*
   * Issue #12256: a {@link DeleteStep} deleting from a source that can name one record twice remembers what it deleted, for the whole
   * statement. That is one entry per deleted record, which a scan of a type or of a bucket - the commonest DELETE, and the one run
   * under {@code BATCH n} to bound memory - has no reason to pay: it cannot name a record twice. The planner tells the step which it is
   * dealing with.
   */
  private RID createVertex() {
    final RID[] rid = new RID[1];
    database.transaction(() -> {
      final MutableVertex vertex = database.newVertex("V").set("k", 1).save();
      rid[0] = vertex.getIdentity();
    });
    return rid[0];
  }

  private boolean dropsRepeatedRecords(final String sql, final Object... args) {
    final boolean[] answer = new boolean[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", sql, args)) {
        final DeleteStep step = rs.getExecutionPlan().orElseThrow().getSteps().stream().filter(DeleteStep.class::isInstance)
            .map(DeleteStep.class::cast).findFirst().orElseThrow();
        answer[0] = step.dropsRepeatedRecords();
      }
    });
    return answer[0];
  }

  // Regression: #12256
  @Test
  void scanOfATypeKeepsNothing() {
    database.getSchema().createVertexType("V");
    database.getSchema().createDocumentType("D");
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM V")).isFalse();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM V WHERE k = 1")).isFalse();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM V WHERE k IN [1, 2] LIMIT 10 BATCH 5")).isFalse();
    assertThat(dropsRepeatedRecords("DELETE FROM D")).isFalse();
  }

  // Regression: #12256
  @Test
  void scanOfABucketKeepsNothing() {
    database.getSchema().createVertexType("V");
    final String bucket = database.getSchema().getType("V").getBuckets(false).getFirst().getName();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM bucket:" + bucket)).isFalse();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM bucket:" + bucket + " WHERE k = 1")).isFalse();
  }

  // Regression: #12256
  @Test
  void subqueryKeepsWhatItDeleted() {
    database.getSchema().createVertexType("V");
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM (SELECT FROM V)")).isTrue();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM (SELECT expand(out()) FROM V WHERE k = 0) BATCH 10")).isTrue();
  }

  // Regression: #12256
  @Test
  void listOfRidsKeepsWhatItDeleted() {
    database.getSchema().createVertexType("V");
    final RID first = createVertex();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM [" + first + ", " + first + "]")).isTrue();
    final RID second = createVertex();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM " + second)).isTrue();
  }

  // Regression: #12256
  @Test
  void parametersKeepWhatTheyDeleted() {
    database.getSchema().createVertexType("V");
    final RID first = createVertex();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM [?, ?]", first, first)).isTrue();
    final RID second = createVertex();
    assertThat(dropsRepeatedRecords("DELETE VERTEX FROM ?", second)).isTrue();
  }

  /*
   * Regression test for issue #12256: {@code DELETE VERTEX FROM (SELECT expand(out()) FROM V WHERE k = 0)} failed with a 404
   * telling the operator to run CHECK DATABASE FIX when vertex k=0 had two parallel edges to one neighbour: the subquery names
   * that neighbour twice, the first row deleted it and the second row could not. The statement deletes the set of records it
   * names, so a record an earlier row of the statement deleted is skipped.
   */
  private void createGraph() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("F");
    database.getSchema().buildEdgeType().withName("L").withLightweight(true).create();
    database.transaction(() -> {
      final MutableVertex v0 = database.newVertex("V").set("k", 0).save();
      final MutableVertex v1 = database.newVertex("V").set("k", 1).save();
      final MutableVertex v2 = database.newVertex("V").set("k", 2).save();
      v0.newEdge("F", v1);
      v0.newEdge("F", v1);
      v0.newEdge("F", v2);
    });
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Long>getProperty("n");
    }
  }

  private long deleted(final String sql) {
    final long[] count = { -1 };
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", sql)) {
        count[0] = rs.next().<Long>getProperty("count");
      }
    });
    return count[0];
  }

  private void assertCheckDatabaseClean() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Long>getProperty("totalWarnings")).isZero();
      assertThat(check.<Long>getProperty("totalErrors")).isZero();
    }
  }

  // Regression: #12256
  @Test
  void deleteVertexOfNeighboursReachedTwice() {
    createGraph();
    assertThat(deleted("DELETE VERTEX FROM (SELECT expand(out()) FROM V WHERE k = 0)")).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM F")).isZero();
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  @Test
  void deleteFromNeighboursReachedTwice() {
    createGraph();
    assertThat(deleted("DELETE FROM (SELECT expand(out()) FROM V WHERE k = 0)")).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(1L);
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  @Test
  void deleteVertexOfSourceReachedTwiceFromTheIncomingSide() {
    createGraph();
    assertThat(deleted("DELETE VERTEX FROM (SELECT expand(in()) FROM V WHERE k = 1)")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(2L);
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  @Test
  void returnBeforeAnswersEachDeletedRecordOnce() {
    createGraph();
    final long[] rows = { 0 };
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE VERTEX FROM (SELECT expand(out()) FROM V WHERE k = 0) RETURN BEFORE")) {
        while (rs.hasNext()) {
          rs.next();
          rows[0]++;
        }
      }
    });
    assertThat(rows[0]).isEqualTo(2L);
  }

  // Regression: #12256
  /**
   * The step is pulled once per batch of {@link AbstractExecutionStep#DEFAULT_FETCH_RECORDS_PER_PULL} rows: a neighbour named by
   * rows in different batches is still deleted once, so the set of deleted records lives as long as the statement, not the pull.
   * The ORDER BY reads every row before the first delete: without it, the delete of the neighbour takes the remaining parallel
   * edges out of the expansion still being read, and the rows of the later batches never come.
   */
  @Test
  void duplicatesStraddlingAPullBoundaryAreDeletedOnce() {
    createGraph();
    final int parallel = AbstractExecutionStep.DEFAULT_FETCH_RECORDS_PER_PULL * 2 + 50;
    addParallelEdgesToTheFirstNeighbour(parallel);
    final String source = "(SELECT FROM (SELECT expand(out()) FROM V WHERE k = 0) ORDER BY k)";
    assertThat(count("SELECT count(*) AS n FROM " + source)).isGreaterThan(AbstractExecutionStep.DEFAULT_FETCH_RECORDS_PER_PULL * 2L);
    assertThat(deleted("DELETE VERTEX FROM " + source)).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM F")).isZero();
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  /**
   * {@code BATCH n} commits every n rows and the transaction forgets what it deleted at each commit: the statement must not, or a
   * neighbour named again after a commit boundary fails as it did before the fix.
   */
  @Test
  void duplicatesStraddlingABatchCommitAreDeletedOnce() {
    createGraph();
    addParallelEdgesToTheFirstNeighbour(10);
    final String source = "(SELECT FROM (SELECT expand(out()) FROM V WHERE k = 0) ORDER BY k)";
    assertThat(count("SELECT count(*) AS n FROM " + source)).isEqualTo(13L);
    assertThat(deleted("DELETE VERTEX FROM " + source + " BATCH 1")).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM F")).isZero();
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  /** A list of RIDs can name a record twice. */
  @Test
  void ridListNamingARecordTwiceDeletesItOnce() {
    createGraph();
    final RID rid = ridOfVertex(1);
    assertThat(deleted("DELETE VERTEX FROM [" + rid + ", " + rid + "]")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM F")).isEqualTo(1L);
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  /** A list of parameters can name a record twice. */
  @Test
  void parametersNamingARecordTwiceDeleteItOnce() {
    createGraph();
    final RID rid = ridOfVertex(1);
    final long[] answered = { -1 };
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE VERTEX FROM [?, ?]", rid, rid)) {
        answered[0] = rs.next().<Long>getProperty("count");
      }
    });
    assertThat(answered[0]).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(2L);
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  /**
   * A scan of a type does not keep the records it deleted, so it must never be handed one twice: an index lookup that several
   * conditions of an IN or an OR can reach one record through answers it once.
   */
  @ParameterizedTest
  @ValueSource(strings = { "k IN [1, 1, 2]", "k = 1 OR k = 1 OR k = 2", "k = 1 OR k > 0", "k IN [1, 2] OR k = 2" })
  void indexedScanOfATypeDeletesEachRecordOnce(final String where) {
    createGraph();
    database.getSchema().getType("V").createProperty("k", Type.INTEGER);
    database.getSchema().getType("V").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
    assertThat(deleted("DELETE VERTEX FROM V WHERE " + where)).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(1L);
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  /** The same guard for a scan of one bucket. */
  @Test
  void scanOfABucketDeletesEachRecordOnce() {
    createGraph();
    final String bucket = database.getSchema().getBucketById(ridOfVertex(1).getBucketId()).getName();
    assertThat(deleted("DELETE VERTEX FROM bucket:" + bucket + " WHERE k = 1")).isEqualTo(1L);
    assertThat(count("SELECT count(*) AS n FROM V WHERE k = 1")).isZero();
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(2L);
    assertCheckDatabaseClean();
  }

  private void addParallelEdgesToTheFirstNeighbour(final int parallel) {
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE k = 0")) {
        final MutableVertex v0 = rs.next().getVertex().orElseThrow().modify();
        try (final ResultSet targets = database.query("sql", "SELECT FROM V WHERE k = 1")) {
          final MutableVertex v1 = targets.next().getVertex().orElseThrow().modify();
          for (int i = 0; i < parallel; i++)
            v0.newEdge("F", v1);
        }
      }
    });
  }

  private RID ridOfVertex(final int k) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE k = " + k)) {
      return rs.next().getIdentity().orElseThrow();
    }
  }

  // Regression: #12256
  /** A projection carrying the @rid of a record deletes that record: one named twice is deleted once. */
  @Test
  void ridProjectionNamingOneRecordTwiceDeletesItOnce() {
    createGraph();
    assertThat(deleted("DELETE FROM (SELECT @rid FROM (SELECT expand(out()) FROM V WHERE k = 0))")).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(1L);
    assertCheckDatabaseClean();
  }

  // Regression: #12256
  /** A row that is not a record and carries no @rid has nothing to delete: the statement is still refused, deleting nothing. */
  @Test
  void rowThatIsNotARecordIsStillRefused() {
    createGraph();
    assertThatThrownBy(() -> deleted("DELETE FROM (SELECT k FROM V WHERE k > 0)")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("not a record");
    assertThat(count("SELECT count(*) AS n FROM V")).isEqualTo(3L);
  }

  // Regression: #12256
  /** Parallel lightweight edges share one RID and are still distinct edges: each row deletes one of them. */
  @Test
  void parallelLightweightEdgesAreEachDeleted() {
    createGraph();
    database.transaction(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE k = 0")) {
        final MutableVertex v0 = rs.next().getVertex().orElseThrow().modify();
        try (final ResultSet targets = database.query("sql", "SELECT FROM V WHERE k = 1")) {
          final MutableVertex v1 = targets.next().getVertex().orElseThrow().modify();
          v0.newEdge("L", v1);
          v0.newEdge("L", v1);
        }
      }
    });
    assertThat(count("SELECT count(*) AS n FROM L")).isEqualTo(2L);
    assertThat(deleted("DELETE FROM (SELECT expand(outE('L')) FROM V WHERE k = 0)")).isEqualTo(2L);
    assertThat(count("SELECT count(*) AS n FROM L")).isZero();
    assertCheckDatabaseClean();
  }

  /*
   * Issue #11620: the grammar accepted {@code DELETE VERTEX FROM ...} but the builder never read the keyword, so the statement
   * rendered (in EXPLAIN, and in every stored rendering) as a plain {@code DELETE FROM}, and the keyword meant nothing. It is now
   * kept on the AST, rendered back, and does what it says: only vertices are deleted, a target that is not a vertex type, or a
   * record that is not a vertex, is refused before anything is deleted for it.
   */
  private RID vertex1;

  private RID vertex2;

  private RID document;

  private void createDeleteVertexSchema() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Person");
      database.getSchema().createEdgeType("Knows");
      database.getSchema().createDocumentType("Note");
      database.getSchema().getType("Person").createProperty("name", "STRING");
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Person", "name");

      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      a.newEdge("Knows", b);
      vertex1 = a.getIdentity();
      vertex2 = b.getIdentity();
      document = database.newDocument("Note").set("text", "n").save().getIdentity();
    });
  }

  // Regression: #11620
  @Test
  void theModifierRoundTrips() {
    createDeleteVertexSchema();
    for (final String query : List.of(//
        "DELETE VERTEX FROM Person",//
        "DELETE VERTEX FROM Person WHERE name = 'a'",//
        "DELETE VERTEX FROM Person RETURN BEFORE WHERE name = 'a' LIMIT 1",//
        "DELETE VERTEX FROM Person WHERE name = 'a' RETURNING @rid",//
        // control: the plain form stays plain
        "DELETE FROM Person WHERE name = 'a'")) {
      final String rendered = render(query);
      assertThat(rendered).as("'%s' rendered as '%s'", query, rendered).startsWith(query.substring(0, query.indexOf(" FROM")));
      assertThat(parse(rendered)).as("'%s' rendered as '%s'", query, rendered).isEqualTo(parse(query));
      assertThat(render(rendered)).isEqualTo(rendered);
    }
    assertThat(parse("DELETE VERTEX FROM Person")).isNotEqualTo(parse("DELETE FROM Person"));
    assertThat(parse("DELETE VERTEX FROM Person").copy()).isEqualTo(parse("DELETE VERTEX FROM Person"));
  }

  // Regression: #11620
  @Test
  void explainShowsTheModifier() {
    createDeleteVertexSchema();
    try (final ResultSet rs = database.command("sql", "EXPLAIN DELETE VERTEX FROM Person WHERE name = 'a'")) {
      final String plan = rs.next().getProperty("executionPlanAsString");
      assertThat(plan).contains("+ DELETE VERTEX");
    }
  }

  // Regression: #11620
  @Test
  void deletesTheVertexAndItsEdges() {
    createDeleteVertexSchema();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE VERTEX FROM Person WHERE name = 'a'")) {
        assertThat(rs.next().<Long>getProperty("count")).isEqualTo(1L);
      }
    });
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person")).isEqualTo(1L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Knows")).isEqualTo(0L);
  }

  // Regression: #11620
  @Test
  void deletesVerticesNamedByRidAndBySubquery() {
    createDeleteVertexSchema();
    database.transaction(() -> database.command("sql", "DELETE VERTEX FROM " + vertex1).close());
    database.transaction(() -> database.command("sql", "DELETE VERTEX FROM (SELECT FROM Person WHERE name = 'b')").close());
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person")).isEqualTo(0L);
  }

  // Regression: #11620
  @Test
  void returnBeforeAnswersTheDeletedVertices() {
    createDeleteVertexSchema();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE VERTEX FROM Person RETURN BEFORE WHERE name = 'b'")) {
        final Result row = rs.next();
        assertThat(row.<String>getProperty("name")).isEqualTo("b");
        assertThat(rs.hasNext()).isFalse();
      }
    });
  }

  // Regression: #11620
  @Test
  void aTypeThatIsNotAVertexTypeIsRefusedWhetherOrNotItHoldsRecords() {
    createDeleteVertexSchema();
    database.transaction(() -> database.getSchema().createDocumentType("Empty"));
    for (final String type : List.of("Note", "Knows", "Empty"))
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE VERTEX FROM " + type).close()))//
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("is not a vertex type");
    assertThat(countDeleteVertex("SELECT count() AS c FROM Note")).isEqualTo(1L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Knows")).isEqualTo(1L);
  }

  // Regression: #11620
  @Test
  void aRecordThatIsNotAVertexIsRefusedAndNothingIsDeleted() {
    createDeleteVertexSchema();
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "DELETE VERTEX FROM [" + vertex2 + ", " + document + "]").close()))//
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("is not a vertex");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE VERTEX FROM (SELECT FROM Note)").close()))//
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("is not a vertex");
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person")).isEqualTo(2L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Note")).isEqualTo(1L);
  }

  // Regression: #11620
  @Test
  void aVertexDeletedBeforeTheRefusedRecordIsTakenBackWithoutAnExplicitTransaction() {
    createDeleteVertexSchema();
    // The vertex comes first in the target and is deleted before the document is refused: the implicit transaction of the
    // statement rolls it back
    database.setAutoTransaction(true);
    try {
      assertThatThrownBy(() -> database.command("sql", "DELETE VERTEX FROM [" + vertex1 + ", " + document + "]").close())//
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("is not a vertex");
      assertThat(database.isTransactionActive()).isFalse();
    } finally {
      database.setAutoTransaction(false);
    }
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person")).isEqualTo(2L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Knows")).isEqualTo(1L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Note")).isEqualTo(1L);
  }

  // Regression: #11620
  @Test
  void insideATransactionThatGoesOnTheRefusedStatementIsTakenBackAlone() {
    createDeleteVertexSchema();
    database.transaction(() -> {
      database.newVertex("Person").set("name", "c").save();
      // the statement fails after deleting vertex2: only the statement is taken back, the transaction goes on
      assertThatThrownBy(() -> database.command("sql", "DELETE VERTEX FROM [" + vertex2 + ", " + document + "]").close())//
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("is not a vertex");
      database.command("sql", "DELETE FROM Note").close();
    });
    assertThat(countDeleteVertex("SELECT count() AS c FROM Note")).isEqualTo(0L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person WHERE name = 'c'")).isEqualTo(1L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person WHERE name = 'b'")).isEqualTo(1L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person")).isEqualTo(3L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Knows")).isEqualTo(1L);
  }

  // Regression: #11620
  @Test
  void anIndexTargetIsRefused() {
    createDeleteVertexSchema();
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "DELETE VERTEX FROM INDEX:`Person[name]` WHERE key = 'a'").close()))//
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("Cannot apply VERTEX on a delete from index");
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person WHERE name = 'a'")).isEqualTo(1L);
  }

  // Regression: #11620
  @Test
  void thePlainDeleteStillDeletesAnyRecord() {
    createDeleteVertexSchema();
    database.transaction(() -> database.command("sql", "DELETE FROM Note").close());
    database.transaction(() -> database.command("sql", "DELETE FROM Person WHERE name = 'a'").close());
    assertThat(countDeleteVertex("SELECT count() AS c FROM Note")).isEqualTo(0L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Person")).isEqualTo(1L);
    assertThat(countDeleteVertex("SELECT count() AS c FROM Knows")).isEqualTo(0L);
  }

  private long countDeleteVertex(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static Statement parse(final String query) {
    return new SQLAntlrParser(null).parse(query);
  }

  private static String render(final String query) {
    final StringBuilder builder = new StringBuilder();
    parse(query).toString((Map<String, Object>) null, builder);
    return builder.toString();
  }
}
