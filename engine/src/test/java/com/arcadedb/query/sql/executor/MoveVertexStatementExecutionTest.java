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
import com.arcadedb.engine.Bucket;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.LightEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.parser.UpdateOperations;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * original @author Luigi Dell'Aquila (l.dellaquila-(at)-orientdatabase.com)
 * Ported by @author Luca Garulli (l.garulli@arcadedata.com)
 */
class MoveVertexStatementExecutionTest extends TestHelper {

  @Test
  void moveVertex() {
    String vertexClassName1 = "testMoveVertexV1";
    String vertexClassName2 = "testMoveVertexV2";
    String edgeClassName = "testMoveVertexE";
    database.getSchema().createVertexType(vertexClassName1);
    database.getSchema().createVertexType(vertexClassName2);
    database.getSchema().createEdgeType(edgeClassName);

    database.setAutoTransaction(true);

    database.command("sql", "create vertex " + vertexClassName1 + " set name = 'a'");
    database.command("sql", "create vertex " + vertexClassName1 + " set name = 'b'");
    database.command("sql",
        "create edge "
            + edgeClassName
            + " from (select from "
            + vertexClassName1
            + " where name = 'a' ) to (select from "
            + vertexClassName1
            + " where name = 'b' )");

    database.command("sql",
        "MOVE VERTEX (select from "
            + vertexClassName1
            + " where name = 'a') to type:" + vertexClassName2);
    ResultSet rs = database.query("sql", "select from " + vertexClassName1);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select from " + vertexClassName2);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select expand(out()) from " + vertexClassName2);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select expand(in()) from " + vertexClassName1);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();
  }

  @Test
  void moveVertexBatch() {
    String vertexClassName1 = "testMoveVertexBatchV1";
    String vertexClassName2 = "testMoveVertexBatchV2";
    String edgeClassName = "testMoveVertexBatchE";
    database.getSchema().createVertexType(vertexClassName1);
    database.getSchema().createVertexType(vertexClassName2);
    database.getSchema().createEdgeType(edgeClassName);

    database.setAutoTransaction(true);

    database.command("sql", "create vertex " + vertexClassName1 + " set name = 'a'");
    database.command("sql", "create vertex " + vertexClassName1 + " set name = 'b'");
    database.command("sql",
        "create edge "
            + edgeClassName
            + " from (select from "
            + vertexClassName1
            + " where name = 'a' ) to (select from "
            + vertexClassName1
            + " where name = 'b' )");

    database.command("sql",
        "MOVE VERTEX (select from "
            + vertexClassName1
            + " where name = 'a') to type:" + vertexClassName2 + " BATCH 2");
    ResultSet rs = database.query("sql", "select from " + vertexClassName1);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select from " + vertexClassName2);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select expand(out()) from " + vertexClassName2);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select expand(in()) from " + vertexClassName1);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();
  }

  /**
   * Regression test for issue #4347: a single script combining the CREATE and MOVE statements
   * (as reported in the issue from the Studio "SQL Script" mode) must succeed.
   */
  @Test
  void moveVertexByRidInSingleScript() {
    database.transaction(() -> database.command("sqlscript", """
        CREATE VERTEX TYPE testMoveVertexRidSingleA;
        CREATE VERTEX TYPE testMoveVertexRidSingleB;
        CREATE VERTEX testMoveVertexRidSingleA;
        """).close());

    final String[] holder = new String[1];
    database.transaction(() -> {
      try (final ResultSet selectRs = database.query("sql", "select from testMoveVertexRidSingleA")) {
        assertThat(selectRs.hasNext()).isTrue();
        holder[0] = selectRs.next().getElement().get().getIdentity().toString();
      }
    });

    // Reproduces the exact pattern from the issue screenshot: a SELECT followed by MOVE VERTEX <RID> in the same script.
    database.transaction(() -> database.command("sqlscript", """
        SELECT FROM testMoveVertexRidSingleA;
        MOVE VERTEX %s TO TYPE:testMoveVertexRidSingleB;
        """.formatted(holder[0])).close());

    try (final ResultSet check = database.query("sql", "select from testMoveVertexRidSingleA")) {
      assertThat(check.hasNext()).isFalse();
    }
    try (final ResultSet check = database.query("sql", "select from testMoveVertexRidSingleB")) {
      assertThat(check.hasNext()).isTrue();
      check.next();
      assertThat(check.hasNext()).isFalse();
    }
  }

  /**
   * Regression test for issue #4347: MOVE VERTEX from an SQL script using a literal RID
   * caused java.lang.StackOverflowError because the base Statement.createExecutionPlan(CommandContext)
   * recursed into itself for any subclass that did not override it (including MoveVertexStatement).
   */
  @Test
  void moveVertexByRidInScript() {
    database.transaction(() -> database.command("sqlscript", """
        CREATE VERTEX TYPE testMoveVertexRidScriptA;
        CREATE VERTEX TYPE testMoveVertexRidScriptB;
        CREATE VERTEX testMoveVertexRidScriptA;
        """).close());

    final String[] holder = new String[1];
    database.transaction(() -> {
      try (final ResultSet selectRs = database.query("sql", "select from testMoveVertexRidScriptA")) {
        assertThat(selectRs.hasNext()).isTrue();
        holder[0] = selectRs.next().getElement().get().getIdentity().toString();
      }
    });

    database.transaction(
        () -> database.command("sqlscript", "MOVE VERTEX " + holder[0] + " TO TYPE:testMoveVertexRidScriptB;").close());

    try (final ResultSet check = database.query("sql", "select from testMoveVertexRidScriptA")) {
      assertThat(check.hasNext()).isFalse();
    }
    try (final ResultSet check = database.query("sql", "select from testMoveVertexRidScriptB")) {
      assertThat(check.hasNext()).isTrue();
      check.next();
      assertThat(check.hasNext()).isFalse();
    }
  }

  /**
   * Regression test for issue #4347: MOVE VERTEX with a direct RID source
   * caused java.lang.StackOverflowError because the RID expression was not
   * recognized as a record source and was rendered as a type identifier of the form "(#X:Y)".
   */
  @Test
  void moveVertexByRid() {
    final String typeA = "testMoveVertexRidA";
    final String typeB = "testMoveVertexRidB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);

    database.setAutoTransaction(true);

    final ResultSet created = database.command("sql", "create vertex " + typeA);
    assertThat(created.hasNext()).isTrue();
    final String rid = created.next().getElement().get().getIdentity().toString();
    created.close();

    database.command("sql", "MOVE VERTEX " + rid + " TO TYPE:" + typeB).close();

    ResultSet rs = database.query("sql", "select from " + typeA);
    assertThat(rs.hasNext()).isFalse();
    rs.close();

    rs = database.query("sql", "select from " + typeB);
    assertThat(rs.hasNext()).isTrue();
    rs.next();
    assertThat(rs.hasNext()).isFalse();
    rs.close();
  }

  /**
   * Regression test for issue #4461: MOVE VERTEX must return the new RID of the moved (re-created) vertex,
   * for both a literal RID source and a SELECT subquery source.
   */
  @Test
  void moveVertexReturnsNewRid() {
    final String typeA = "testMoveRetA";
    final String typeB = "testMoveRetB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.setAutoTransaction(true);

    final String rid1 = database.command("sql", "create vertex " + typeA).next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX " + rid1 + " TO TYPE:" + typeB)) {
      assertThat(rs.hasNext()).isTrue();
      final Result moved = rs.next();
      assertThat(moved.getIdentity()).isPresent();
      assertThat(moved.getElement().get().getTypeName()).isEqualTo(typeB);
      assertThat(rs.hasNext()).isFalse();
    }

    final String rid2 = database.command("sql", "create vertex " + typeA).next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM " + rid2 + ") TO TYPE:" + typeB)) {
      assertThat(rs.hasNext()).isTrue();
      final Result moved = rs.next();
      assertThat(moved.getIdentity()).isPresent();
      // the moved record is a brand-new record, not the source RID
      assertThat(moved.getIdentity().get().toString()).isNotEqualTo(rid2);
      assertThat(moved.getElement().get().getTypeName()).isEqualTo(typeB);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * Regression test for issue #4461: MOVE VERTEX ... TO bucket:name must parse and move the vertex to the target bucket.
   */
  @Test
  void moveVertexToBucket() {
    final String typeA = "testMoveBucketA";
    database.getSchema().createVertexType(typeA).addBucket(database.getSchema().createBucket("testMoveBucket_extra"));
    database.setAutoTransaction(true);

    final String rid = database.command("sql", "create vertex " + typeA).next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX " + rid + " TO BUCKET:testMoveBucket_extra")) {
      assertThat(rs.hasNext()).isTrue();
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getIdentity().getBucketId())
          .isEqualTo(database.getSchema().getBucketByName("testMoveBucket_extra").getFileId());
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * A vertex moved into a bucket another type owns becomes a vertex of that type, as INSERT INTO BUCKET types a record by the
   * bucket's owner: the move re-created it with its old type there, which the guard of #11206 now refuses, and before it the
   * old type's indexes answered for a record read back as the other type.
   */
  @Test
  void moveVertexToABucketOfAnotherTypeRetypesIt() {
    final String typeA = "testMoveOtherBucketA";
    final String typeB = "testMoveOtherBucketB";
    database.getSchema().createVertexType(typeA).createProperty("name", String.class).createIndex(Schema.INDEX_TYPE.LSM_TREE, false);
    database.getSchema().createVertexType(typeB).createProperty("name", String.class).createIndex(Schema.INDEX_TYPE.LSM_TREE, false);
    final String bucketOfB = database.getSchema().getType(typeB).getBuckets(false).getLast().getName();
    database.setAutoTransaction(true);

    final String rid = database.command("sql", "create vertex " + typeA + " set name = 'moved'").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX " + rid + " TO BUCKET:" + bucketOfB)) {
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getTypeName()).isEqualTo(typeB);
      assertThat(database.getSchema().getBucketById(moved.getIdentity().get().getBucketId()).getName()).isEqualTo(bucketOfB);
    }

    assertThat(database.query("sql", "SELECT FROM " + typeA + " WHERE name = 'moved'").stream().count()).isZero();
    assertThat(database.query("sql", "SELECT FROM " + typeB + " WHERE name = 'moved'").stream().count()).isEqualTo(1);
  }

  /**
   * Regression test for issue #5871: MOVE VERTEX ... TO bucket:&lt;number&gt; (the numeric bucket form) must move the
   * vertex to the target bucket. This form is parsed via {@code Bucket.bucketNumber} rather than {@code bucketName},
   * a path that was silently discarding the parsed bucket id before this fix (the AST builder was constructing the
   * {@link com.arcadedb.query.sql.parser.Bucket} through a constructor that never wired the number into the field).
   */
  @Test
  void moveVertexToBucketNumber() {
    final String typeA = "testMoveBucketNumA";
    final int extraBucketId = database.getSchema().createBucket("testMoveBucketNum_extra").getFileId();
    database.getSchema().createVertexType(typeA).addBucket(database.getSchema().getBucketById(extraBucketId));
    database.setAutoTransaction(true);

    final String rid = database.command("sql", "create vertex " + typeA).next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX " + rid + " TO bucket:" + extraBucketId)) {
      assertThat(rs.hasNext()).isTrue();
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getIdentity().getBucketId()).isEqualTo(extraBucketId);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * Regression test for issue #4461: the SET/REMOVE/MERGE/CONTENT operations must be applied to the moved (re-created)
   * vertex. Previously they were silently applied to the stale source record and lost.
   */
  @Test
  void moveVertexWithUpdateOperations() {
    final String typeA = "testMoveOpsA";
    final String typeB = "testMoveOpsB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.setAutoTransaction(true);

    // SET
    String rid = database.command("sql", "create vertex " + typeA + " set somefield = 0").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " SET somefield = 1")) {
      assertThat(rs.next().<Integer>getProperty("somefield")).isEqualTo(1);
    }

    // REMOVE
    rid = database.command("sql", "create vertex " + typeA + " set somefield = 0").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " REMOVE somefield")) {
      assertThat(rs.next().hasProperty("somefield")).isFalse();
    }

    // MERGE
    rid = database.command("sql", "create vertex " + typeA + " set somefield = 0").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " MERGE {\"somefield\": 9}")) {
      assertThat(rs.next().<Integer>getProperty("somefield")).isEqualTo(9);
    }

    // CONTENT
    rid = database.command("sql", "create vertex " + typeA + " set somefield = 0").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " CONTENT {\"newfield\": 7}")) {
      final Result moved = rs.next();
      assertThat(moved.<Integer>getProperty("newfield")).isEqualTo(7);
      assertThat(moved.hasProperty("somefield")).isFalse();
    }
  }

  /**
   * Issue #7096: the auto-transaction a MOVE VERTEX opens for itself is rolled back when the statement fails, instead of
   * being committed from the {@code finally} with whatever the statement had moved before failing. The second vertex
   * collides with the first on the target type's unique index, so without the rollback the first would have been
   * moved and the source left with one vertex.
   */
  @Test
  void aFailedMoveVertexRollsBackItsAutoTransaction() {
    final String typeA = "testMoveRollbackA";
    final String typeB = "testMoveRollbackB";
    database.transaction(() -> {
      database.getSchema().createVertexType(typeA);
      final VertexType target = database.getSchema().createVertexType(typeB);
      target.createProperty("name", Type.STRING);
      target.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "name");
      database.command("sql", "create vertex " + typeA + " set name = 'same'").close();
      database.command("sql", "create vertex " + typeA + " set name = 'same'").close();
    });
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX (SELECT FROM " + typeA + ") TO TYPE:" + typeB).close())
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(database.isTransactionActive()).isFalse();

    assertThat(database.countType(typeA, true)).as("nothing moved out of the source").isEqualTo(2);
    assertThat(database.countType(typeB, true)).as("nothing landed in the target").isEqualTo(0);
  }

  /**
   * MERGE with a parameterized payload must be resolved at execution time instead of throwing a NullPointerException.
   */
  @Test
  void moveVertexWithParameterizedMerge() {
    final String typeA = "testMoveMergeParamA";
    final String typeB = "testMoveMergeParamB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.setAutoTransaction(true);

    final String rid = database.command("sql", "create vertex " + typeA + " set somefield = 0").next().getIdentity().get().toString();

    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " MERGE :payload",
        Map.of("payload", Map.of("somefield", 9, "added", "yes")))) {
      final Result moved = rs.next();
      assertThat(moved.<Integer>getProperty("somefield")).isEqualTo(9);
      assertThat(moved.<String>getProperty("added")).isEqualTo("yes");
    }
  }

  /**
   * Issue #12326: CONTENT with a parameter payload replaces the moved vertex's content, exactly as the literal form and
   * {@code UPDATE ... CONTENT :param} do. It used to be accepted and silently ignored: the moved vertex kept its old fields.
   */
  @Test
  void moveVertexWithParameterizedContent() {
    final String typeA = "testMoveContentParamA";
    final String typeB = "testMoveContentParamB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.setAutoTransaction(true);

    database.command("sql", "CREATE VERTEX " + typeA + " CONTENT {\"caseId\":\"param\",\"keep\":1,\"old\":2}").close();

    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM " + typeA + " WHERE caseId = 'param') TO TYPE:" + typeB + " CONTENT :payload",
        Map.of("payload", Map.of("caseId", "param", "newfield", 7)))) {
      final Result moved = rs.next();
      assertThat(moved.<Integer>getProperty("newfield")).isEqualTo(7);
      assertThat(moved.hasProperty("keep")).isFalse();
      assertThat(moved.hasProperty("old")).isFalse();
      assertThat(rs.hasNext()).isFalse();
    }

    try (final ResultSet rs = database.query("sql", "SELECT FROM " + typeB + " WHERE caseId = 'param'")) {
      final Result stored = rs.next();
      assertThat(stored.<Integer>getProperty("newfield")).isEqualTo(7);
      assertThat(stored.hasProperty("keep")).isFalse();
      assertThat(stored.hasProperty("old")).isFalse();
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(countRecords(typeA)).isEqualTo(0);
  }

  /** Issue #12326: the positional form of the parameter payload is honoured too. */
  @Test
  void moveVertexWithPositionalParameterContent() {
    final String typeA = "testMoveContentPosA";
    final String typeB = "testMoveContentPosB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.setAutoTransaction(true);

    final String rid = database.command("sql", "CREATE VERTEX " + typeA + " SET keep = 1").next().getIdentity().get().toString();

    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " CONTENT ?",
        new Object[] { Map.of("newfield", "yes") })) {
      final Result moved = rs.next();
      assertThat(moved.<String>getProperty("newfield")).isEqualTo("yes");
      assertThat(moved.hasProperty("keep")).isFalse();
    }
  }

  /**
   * Issue #12326: a JSON array payload (literal or parameter) gives one item to each moved vertex, in order, as
   * {@code UPDATE ... CONTENT [...]} does.
   */
  @Test
  void moveVertexWithArrayContent() {
    final String typeA = "testMoveContentArrayA";
    final String typeB = "testMoveContentArrayB";
    final String typeC = "testMoveContentArrayC";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.getSchema().createVertexType(typeC);
    database.setAutoTransaction(true);

    final String rid1 = database.command("sql", "CREATE VERTEX " + typeA + " SET keep = 1").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM " + rid1 + ") TO TYPE:" + typeB + " CONTENT [{\"item\": \"literal\"}]")) {
      final Result moved = rs.next();
      assertThat(moved.<String>getProperty("item")).isEqualTo("literal");
      assertThat(moved.hasProperty("keep")).isFalse();
    }

    final String rid2 = database.command("sql", "CREATE VERTEX " + typeA + " SET keep = 2").next().getIdentity().get().toString();
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM " + rid2 + ") TO TYPE:" + typeC + " CONTENT :items",
        Map.of("items", List.of(Map.of("item", "param"))))) {
      final Result moved = rs.next();
      assertThat(moved.<String>getProperty("item")).isEqualTo("param");
      assertThat(moved.hasProperty("keep")).isFalse();
    }
  }

  /** Issue #12326: a parameter payload that is not a map is refused, never silently ignored. */
  @Test
  void moveVertexWithInvalidParameterContentIsRefused() {
    final String typeA = "testMoveContentBadA";
    final String typeB = "testMoveContentBadB";
    database.getSchema().createVertexType(typeA);
    database.getSchema().createVertexType(typeB);
    database.setAutoTransaction(true);

    final String rid = database.command("sql", "CREATE VERTEX " + typeA + " SET keep = 1").next().getIdentity().get().toString();

    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX (SELECT FROM " + rid + ") TO TYPE:" + typeB + " CONTENT :payload",
        Map.of("payload", "not a map")).close()).isInstanceOf(CommandExecutionException.class);
    assertThat(countRecords(typeA)).as("the failed move left the source in place").isEqualTo(1);
    assertThat(countRecords(typeB)).isEqualTo(0);
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + rid)) {
      assertThat(rs.next().<Integer>getProperty("keep")).as("the source kept its content").isEqualTo(1);
    }
  }

  /** Counts the records of a type by scanning them, not from the cached bucket counter {@code countType()} reads. */
  private long countRecords(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM " + typeName)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  /**
   * Issue #12326: a CONTENT operation that reaches the planner with no payload is refused, for UPDATE and MOVE VERTEX alike,
   * instead of chaining no step (UPDATE used to drop it silently). The grammar never builds one, so it is built by hand.
   */
  @Test
  void contentWithoutPayloadIsRefused() {
    final UpdateOperations op = new UpdateOperations();
    op.type = UpdateOperations.TYPE_CONTENT;
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    assertThatThrownBy(() -> UpdateContentStep.of(op, "UPDATE", context)).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("Missing payload for UPDATE ... CONTENT");
    assertThatThrownBy(() -> UpdateContentStep.of(op, "MOVE VERTEX", context)).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("Missing payload for MOVE VERTEX ... CONTENT");
  }

  // ---- #14552: the SET / MERGE / CONTENT values reach the vertex before it is saved and validated in the target type ----

  /** The target type of the issue: a MANDATORY property, a MAX, a NOTNULL, a MIN and a READONLY one. */
  private void createIssue14552Types() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552Source");
      final VertexType target = database.getSchema().createVertexType("Issue14552Target");
      target.createProperty("m", Type.STRING).setMandatory(true);
      target.createProperty("k", Type.INTEGER).setMax("5");
      target.createProperty("n", Type.INTEGER).setNotNull(true);
      target.createProperty("lo", Type.INTEGER).setMin("3");
      final VertexType readOnly = database.getSchema().createVertexType("Issue14552ReadOnly");
      readOnly.createProperty("r", Type.STRING).setReadonly(true);
      database.command("sql", "CREATE VERTEX Issue14552Source SET k = 1, n = 1, lo = 4").close();
      database.command("sql", "CREATE VERTEX Issue14552Source SET k = 9, n = 1, lo = 4").close();
    });
    database.setAutoTransaction(true);
  }

  private Result moveVertexOfIssue14552(final String where, final String tail) {
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552Source WHERE k = " + where + ") TO TYPE:Issue14552Target " + tail)) {
      final Result moved = rs.next();
      assertThat(rs.hasNext()).isFalse();
      return moved;
    }
  }

  /** A MANDATORY property of the target type is given by the SET of the same statement, as INSERT INTO X SET does. */
  @Test
  void aSetCanSatisfyAMandatoryPropertyOfTheTargetType() {
    createIssue14552Types();

    final Result moved = moveVertexOfIssue14552("1", "SET m = 'x'");

    assertThat(moved.getElement().get().getTypeName()).isEqualTo("Issue14552Target");
    assertThat(moved.<String>getProperty("m")).isEqualTo("x");
    assertThat(countRecords("Issue14552Source")).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "SELECT FROM Issue14552Target")) {
      final Result stored = rs.next();
      assertThat(stored.<String>getProperty("m")).isEqualTo("x");
      assertThat(stored.<Integer>getProperty("k")).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** The same for MERGE. */
  @Test
  void aMergeCanSatisfyAMandatoryPropertyOfTheTargetType() {
    createIssue14552Types();

    final Result moved = moveVertexOfIssue14552("1", "MERGE {\"m\": \"x\"}");

    assertThat(moved.<String>getProperty("m")).isEqualTo("x");
    assertThat(moved.<Integer>getProperty("k")).isEqualTo(1);
    assertThat(countRecords("Issue14552Source")).isEqualTo(1);
    assertThat(countRecords("Issue14552Target")).isEqualTo(1);
  }

  /** The same for CONTENT, which replaces every property. */
  @Test
  void aContentCanSatisfyTheConstraintsOfTheTargetType() {
    createIssue14552Types();

    final Result moved = moveVertexOfIssue14552("1", "CONTENT {\"k\": 1, \"m\": \"x\", \"n\": 2}");

    assertThat(moved.<String>getProperty("m")).isEqualTo("x");
    assertThat(moved.<Integer>getProperty("n")).isEqualTo(2);
    assertThat(moved.hasProperty("lo")).as("CONTENT replaced the old properties").isFalse();
    assertThat(countRecords("Issue14552Source")).isEqualTo(1);
    assertThat(countRecords("Issue14552Target")).isEqualTo(1);
  }

  /** A value over the MAX of the target type is brought under it by the SET of the same statement. */
  @Test
  void aSetCanBringAValueUnderTheMaxOfTheTargetType() {
    createIssue14552Types();

    final Result moved = moveVertexOfIssue14552("9", "SET m = 'x', k = 2");

    assertThat(moved.<Integer>getProperty("k")).isEqualTo(2);
    assertThat(moved.<String>getProperty("m")).isEqualTo("x");
    try (final ResultSet rs = database.query("sql", "SELECT FROM Issue14552Target")) {
      final Result stored = rs.next();
      assertThat(stored.<Integer>getProperty("k")).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** A NOTNULL and a MIN of the target type: a value the vertex does not have, and one below the MIN, both given by the SET. */
  @Test
  void aSetCanSatisfyANotNullAndAMinOfTheTargetType() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552NnSource");
      final VertexType target = database.getSchema().createVertexType("Issue14552NnTarget");
      target.createProperty("n", Type.INTEGER).setNotNull(true);
      target.createProperty("lo", Type.INTEGER).setMin("3");
      database.command("sql", "CREATE VERTEX Issue14552NnSource SET n = null, lo = 1").close();
    });
    database.setAutoTransaction(true);

    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552NnSource) TO TYPE:Issue14552NnTarget SET n = 7, lo = 5")) {
      final Result moved = rs.next();
      assertThat(moved.<Integer>getProperty("n")).isEqualTo(7);
      assertThat(moved.<Integer>getProperty("lo")).isEqualTo(5);
    }
    assertThat(countRecords("Issue14552NnSource")).isZero();
    assertThat(countRecords("Issue14552NnTarget")).isEqualTo(1);
  }

  /** A READONLY property of the target type can be given, as it can on a new record: the move creates the vertex there. */
  @Test
  void aSetCanGiveAReadonlyPropertyOfTheTargetType() {
    createIssue14552Types();

    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552Source WHERE k = 9) TO TYPE:Issue14552ReadOnly SET r = 'x'")) {
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getTypeName()).isEqualTo("Issue14552ReadOnly");
      assertThat(moved.<String>getProperty("r")).isEqualTo("x");
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM Issue14552ReadOnly")) {
      assertThat(rs.next().<String>getProperty("r")).isEqualTo("x");
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(countRecords("Issue14552Source")).isEqualTo(1);
  }

  /** The bucket form goes through the same move, so it takes the values the same way. */
  @Test
  void aSetCanSatisfyAMandatoryPropertyWhenMovingToABucket() {
    createIssue14552Types();
    final String bucket = database.getSchema().getType("Issue14552Target").getBuckets(false).getFirst().getName();

    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552Source WHERE k = 1) TO BUCKET:" + bucket + " SET m = 'x'")) {
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getTypeName()).isEqualTo("Issue14552Target");
      assertThat(moved.<String>getProperty("m")).isEqualTo("x");
    }
    assertThat(countRecords("Issue14552Source")).isEqualTo(1);
    assertThat(countRecords("Issue14552Target")).isEqualTo(1);
  }

  /** The values of the SET are written to the vertex that is moved and the edges follow it: nothing is left of the old record. */
  @Test
  void aMoveWithASetKeepsTheEdgesOfTheVertex() {
    aMoveKeepsTheEdgesOfTheVertex("SET m = 'x'");
  }

  /** The same for MERGE. */
  @Test
  void aMoveWithAMergeKeepsTheEdgesOfTheVertex() {
    aMoveKeepsTheEdgesOfTheVertex("MERGE {\"m\": \"x\"}");
  }

  /** The same for CONTENT, which replaces every property. */
  @Test
  void aMoveWithAContentKeepsTheEdgesOfTheVertex() {
    aMoveKeepsTheEdgesOfTheVertex("CONTENT {\"k\": 1, \"m\": \"x\", \"n\": 2}");
  }

  private void aMoveKeepsTheEdgesOfTheVertex(final String tail) {
    createIssue14552Types();
    database.transaction(() -> {
      database.getSchema().createEdgeType("Issue14552Edge");
      database.command("sql",
          "CREATE EDGE Issue14552Edge FROM (SELECT FROM Issue14552Source WHERE k = 1) TO (SELECT FROM Issue14552Source WHERE k = 9)")
          .close();
    });

    final Result moved = moveVertexOfIssue14552("1", tail);

    final Vertex movedVertex = moved.getVertex().get();
    assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue14552Edge")).isEqualTo(1);
    assertThat(movedVertex.countEdges(Vertex.DIRECTION.IN, "Issue14552Edge")).isZero();
    try (final ResultSet rs = database.query("sql", "SELECT FROM Issue14552Source")) {
      final Vertex remaining = rs.next().getVertex().get();
      assertThat(remaining.countEdges(Vertex.DIRECTION.IN, "Issue14552Edge")).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** A SET that does not satisfy the target type is still refused, and the refusal moves nothing. */
  @Test
  void aSetThatDoesNotSatisfyTheTargetTypeIsStillRefused() {
    createIssue14552Types();

    assertThatThrownBy(() -> database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552Source WHERE k = 9) TO TYPE:Issue14552Target SET m = 'x'").close())
        .hasMessageContaining("greater than 5");

    assertThat(countRecords("Issue14552Source")).as("the source stayed").isEqualTo(2);
    assertThat(countRecords("Issue14552Target")).isZero();
  }

  /**
   * A property both types declare, with different types: the values of the SET / MERGE / CONTENT are read as the TARGET type declares
   * the property, as INSERT INTO does. Read by the source type first they were refused, or changed, before the target saw them.
   */
  @Test
  void theValuesOfTheStatementAreConvertedByTheTargetTypeNotBySourceType() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552ConvSource").createProperty("x", Type.INTEGER);
      database.getSchema().createVertexType("Issue14552ConvTarget").createProperty("x", Type.STRING);
      for (int i = 0; i < 4; i++)
        database.command("sql", "CREATE VERTEX Issue14552ConvSource SET x = " + i).close();
    });
    database.setAutoTransaction(true);

    for (final String tail : new String[] { "SET x = 'abc'", "MERGE {\"x\": \"abc\"}", "CONTENT {\"x\": \"abc\"}" })
      try (final ResultSet rs = database.command("sql",
          "MOVE VERTEX (SELECT FROM Issue14552ConvSource LIMIT 1) TO TYPE:Issue14552ConvTarget " + tail)) {
        assertThat(rs.next().<String>getProperty("x")).as(tail).isEqualTo("abc");
      }

    final String bucket = database.getSchema().getType("Issue14552ConvTarget").getBuckets(false).getFirst().getName();
    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552ConvSource LIMIT 1) TO BUCKET:" + bucket + " SET x = 'abc'")) {
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getTypeName()).isEqualTo("Issue14552ConvTarget");
      assertThat(moved.<String>getProperty("x")).isEqualTo("abc");
    }
    assertThat(countRecords("Issue14552ConvSource")).isZero();
    assertThat(countRecords("Issue14552ConvTarget")).isEqualTo(4);
  }

  /** A property only the source type declares: the target type holds whatever the statement gives it, as it holds an INSERT's. */
  @Test
  void aPropertyOnlyTheSourceTypeDeclaresTakesWhateverTheStatementGives() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552LooseSource").createProperty("x", Type.INTEGER);
      database.getSchema().createVertexType("Issue14552LooseTarget");
      database.command("sql", "CREATE VERTEX Issue14552LooseSource SET x = 1").close();
    });
    database.setAutoTransaction(true);

    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552LooseSource) TO TYPE:Issue14552LooseTarget SET x = 'abc'")) {
      final Result moved = rs.next();
      assertThat(moved.getElement().get().getTypeName()).isEqualTo("Issue14552LooseTarget");
      assertThat(moved.<String>getProperty("x")).isEqualTo("abc");
    }
    assertThat(countRecords("Issue14552LooseSource")).isZero();
    assertThat(countRecords("Issue14552LooseTarget")).isEqualTo(1);
  }

  /** The time of a DATETIME of the target type survives a source type that declares the same property as a DATE. */
  @Test
  void aDatetimeOfTheTargetTypeKeepsItsTimeWhenTheSourceTypeDeclaresADate() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552DateSource").createProperty("d", Type.DATE);
      database.getSchema().createVertexType("Issue14552DateTarget").createProperty("d", Type.DATETIME);
      database.command("sql", "CREATE VERTEX Issue14552DateSource SET d = date('2024-01-01', 'yyyy-MM-dd')").close();
    });
    database.setAutoTransaction(true);
    final String value = "date('2024-05-06 10:20:30', 'yyyy-MM-dd HH:mm:ss')";

    final Object inserted;
    try (final ResultSet rs = database.command("sql", "INSERT INTO Issue14552DateTarget SET d = " + value)) {
      inserted = rs.next().getProperty("d");
    }
    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM Issue14552DateSource) TO TYPE:Issue14552DateTarget SET d = " + value)) {
      assertThat(rs.next().<Object>getProperty("d")).as("as INSERT INTO gives it").isEqualTo(inserted);
    }
  }

  /** A REMOVE of a property the SOURCE type makes MANDATORY is not refused: the vertex is validated in the target type alone. */
  @Test
  void aRemoveOfAPropertyMandatoryInTheSourceTypeIsNotRefused() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552MandSource").createProperty("s", Type.STRING).setMandatory(true);
      database.getSchema().createVertexType("Issue14552MandTarget");
      database.command("sql", "CREATE VERTEX Issue14552MandSource SET s = 'a', keep = 1").close();
    });
    database.setAutoTransaction(true);

    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM Issue14552MandSource) TO TYPE:Issue14552MandTarget REMOVE s")) {
      final Result moved = rs.next();
      assertThat(moved.hasProperty("s")).isFalse();
      assertThat(moved.<Integer>getProperty("keep")).isEqualTo(1);
    }
    assertThat(countRecords("Issue14552MandSource")).isZero();
    assertThat(countRecords("Issue14552MandTarget")).isEqualTo(1);
  }

  /**
   * A move re-creates the vertex, so a READONLY property of the target type can be given by the statement even when the type does not
   * change, as INSERT INTO gives it: what the record holds after the move is a new record's, not the update of the old one.
   */
  @Test
  void aMoveInsideOneTypeCanGiveItsReadonlyProperty() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552SameType").createProperty("r", Type.STRING).setReadonly(true);
      database.command("sql", "CREATE VERTEX Issue14552SameType SET r = 'old'").close();
    });
    database.setAutoTransaction(true);

    try (final ResultSet rs = database.command("sql", "MOVE VERTEX (SELECT FROM Issue14552SameType) TO TYPE:Issue14552SameType SET r = 'new'")) {
      assertThat(rs.next().<String>getProperty("r")).isEqualTo("new");
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM Issue14552SameType")) {
      assertThat(rs.next().<String>getProperty("r")).isEqualTo("new");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** A SET expression reads the properties the vertex holds, as before the move: the record it is written to starts as a copy of them. */
  @Test
  void aSetExpressionReadsThePropertiesOfTheMovedVertex() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue14552ExprSource");
      database.getSchema().createVertexType("Issue14552ExprTarget");
      database.command("sql", "CREATE VERTEX Issue14552ExprSource SET a = 1, b = 5").close();
    });
    database.setAutoTransaction(true);

    try (final ResultSet rs = database.command("sql",
        "MOVE VERTEX (SELECT FROM Issue14552ExprSource) TO TYPE:Issue14552ExprTarget SET a = b, b = a, sum = a + b")) {
      final Result moved = rs.next();
      assertThat(moved.<Integer>getProperty("a")).as("every right-hand side reads the row as it was").isEqualTo(5);
      assertThat(moved.<Integer>getProperty("b")).isEqualTo(1);
      assertThat(moved.<Integer>getProperty("sum")).isEqualTo(6);
    }
  }

  // ---- #7148: moving a vertex must not reverse incoming edges ----

  /** Regression test for issue #7148. */
  @Test
  void movingTheIncomingEndpointPreservesDirectionAndProperties() {
    final RID[] vertices = new RID[3];
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue7148Source");
      database.getSchema().createVertexType("Issue7148OldTarget");
      database.getSchema().createVertexType("Issue7148NewTarget");
      database.getSchema().createEdgeType("Issue7148Regular");
      database.getSchema().buildEdgeType().withName("Issue7148Light").withLightweight(true).create();

      final MutableVertex regularSource = database.newVertex("Issue7148Source");
      regularSource.set("uid", "regular-source");
      regularSource.save();
      vertices[0] = regularSource.getIdentity();

      final MutableVertex lightSource = database.newVertex("Issue7148Source");
      lightSource.set("uid", "light-source");
      lightSource.save();
      vertices[1] = lightSource.getIdentity();

      final MutableVertex target = database.newVertex("Issue7148OldTarget");
      target.set("uid", "target");
      target.save();
      vertices[2] = target.getIdentity();

      regularSource.newEdge("Issue7148Regular", target, "tag", "preserved").save();
      lightSource.newEdge("Issue7148Light", target);
    });

    final RID moved = moveVertexToType(vertices[2], "Issue7148NewTarget");

    database.transaction(() -> {
      final Vertex regularSource = vertices[0].asVertex(true);
      final Edge regular = regularSource.getEdges(Vertex.DIRECTION.OUT, "Issue7148Regular").getFirstOrNull();
      assertThat(regular).isNotNull();
      assertThat(regular.getOut()).isEqualTo(vertices[0]);
      assertThat(regular.getIn()).isEqualTo(moved);
      assertThat(regular.getString("tag")).isEqualTo("preserved");
      assertThat(regularSource.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "Issue7148Regular"))
          .containsExactly(moved);

      final Vertex lightSource = vertices[1].asVertex(true);
      final Edge light = lightSource.getEdges(Vertex.DIRECTION.OUT, "Issue7148Light").getFirstOrNull();
      assertThat(light).isInstanceOf(LightEdge.class);
      assertThat(light.getOut()).isEqualTo(vertices[1]);
      assertThat(light.getIn()).isEqualTo(moved);
      assertThat(lightSource.getConnectedVertexRIDs(Vertex.DIRECTION.OUT, "Issue7148Light"))
          .containsExactly(moved);

      final Vertex movedVertex = moved.asVertex(true);
      assertThat(movedVertex.getConnectedVertexRIDs(Vertex.DIRECTION.IN, "Issue7148Regular"))
          .containsExactly(vertices[0]);
      assertThat(movedVertex.getConnectedVertexRIDs(Vertex.DIRECTION.IN, "Issue7148Light"))
          .containsExactly(vertices[1]);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue7148Regular", "Issue7148Light")).isZero();
    });
  }

  /** Regression test for issue #7148. */
  @Test
  void movingASelfLoopRecreatesEachEdgeOnceAgainstTheNewRid() {
    final RID[] original = new RID[1];
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue7148LoopOld");
      database.getSchema().createVertexType("Issue7148LoopNew");
      database.getSchema().createEdgeType("Issue7148RegularLoop");
      database.getSchema().buildEdgeType().withName("Issue7148LightLoop").withLightweight(true).create();

      final MutableVertex vertex = database.newVertex("Issue7148LoopOld");
      vertex.save();
      original[0] = vertex.getIdentity();
      vertex.newEdge("Issue7148RegularLoop", vertex, "tag", "loop").save();
      vertex.newEdge("Issue7148LightLoop", vertex);
    });

    final RID moved = moveVertexToType(original[0], "Issue7148LoopNew");

    database.transaction(() -> {
      final Vertex movedVertex = moved.asVertex(true);

      assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue7148RegularLoop")).isEqualTo(1);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.IN, "Issue7148RegularLoop")).isEqualTo(1);
      final Edge regular = movedVertex.getEdges(Vertex.DIRECTION.OUT, "Issue7148RegularLoop").getFirstOrNull();
      assertThat(regular).isNotNull();
      assertThat(regular.getOut()).isEqualTo(moved);
      assertThat(regular.getIn()).isEqualTo(moved);
      assertThat(regular.getString("tag")).isEqualTo("loop");

      assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue7148LightLoop")).isEqualTo(1);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.IN, "Issue7148LightLoop")).isEqualTo(1);
      final Edge light = movedVertex.getEdges(Vertex.DIRECTION.OUT, "Issue7148LightLoop").getFirstOrNull();
      assertThat(light).isInstanceOf(LightEdge.class);
      assertThat(light.getOut()).isEqualTo(moved);
      assertThat(light.getIn()).isEqualTo(moved);
    });
  }

  /**
   * Regression test for issue #7148.
   * <p>
   * Every incoming edge of a super-node is recreated from the same source vertex, whose outgoing edge list is
   * rewritten once per edge. Reusing one cached source instance across the whole loop must not lose any of those
   * appends, and the moved vertex must end up with all of them on its IN side and none on its OUT side.
   */
  @Test
  void manyIncomingEdgesFromASingleSourceAreAllPreserved() {
    final int edges = 25;
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue7148FanSource");
      database.getSchema().createVertexType("Issue7148FanOld");
      database.getSchema().createVertexType("Issue7148FanNew");
      database.getSchema().createEdgeType("Issue7148Fan");

      final MutableVertex source = database.newVertex("Issue7148FanSource");
      source.save();
      vertices[0] = source.getIdentity();

      final MutableVertex target = database.newVertex("Issue7148FanOld");
      target.save();
      vertices[1] = target.getIdentity();

      for (int i = 0; i < edges; i++)
        source.newEdge("Issue7148Fan", target, "seq", i).save();
    });

    final RID moved = moveVertexToType(vertices[1], "Issue7148FanNew");

    database.transaction(() -> {
      final Vertex source = vertices[0].asVertex(true);
      assertThat(source.countEdges(Vertex.DIRECTION.OUT, "Issue7148Fan")).isEqualTo(edges);

      final Vertex movedVertex = moved.asVertex(true);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.IN, "Issue7148Fan")).isEqualTo(edges);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue7148Fan")).isZero();

      final Set<Integer> sequences = new HashSet<>();
      for (final Edge edge : source.getEdges(Vertex.DIRECTION.OUT, "Issue7148Fan")) {
        assertThat(edge.getOut()).isEqualTo(vertices[0]);
        assertThat(edge.getIn()).isEqualTo(moved);
        sequences.add(edge.getInteger("seq"));
      }
      assertThat(sequences).hasSize(edges);
    });
  }

  /**
   * Regression test for issue #7148.
   * <p>
   * The same neighbour on both sides: the moved vertex holds one edge towards it and one edge from it. The
   * neighbour appears in the outgoing and the incoming collection with a different edge each time, so neither may
   * be mistaken for a self-loop and skipped.
   */
  @Test
  void anEdgePairWithTheSameNeighbourKeepsBothDirections() {
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue7148PairPeer");
      database.getSchema().createVertexType("Issue7148PairOld");
      database.getSchema().createVertexType("Issue7148PairNew");
      database.getSchema().createEdgeType("Issue7148Pair");

      final MutableVertex peer = database.newVertex("Issue7148PairPeer");
      peer.save();
      vertices[0] = peer.getIdentity();

      final MutableVertex target = database.newVertex("Issue7148PairOld");
      target.save();
      vertices[1] = target.getIdentity();

      peer.newEdge("Issue7148Pair", target, "dir", "incoming").save();
      target.newEdge("Issue7148Pair", peer, "dir", "outgoing").save();
    });

    final RID moved = moveVertexToType(vertices[1], "Issue7148PairNew");

    database.transaction(() -> {
      final Vertex movedVertex = moved.asVertex(true);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.IN, "Issue7148Pair")).isEqualTo(1);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue7148Pair")).isEqualTo(1);

      final Edge incoming = movedVertex.getEdges(Vertex.DIRECTION.IN, "Issue7148Pair").getFirstOrNull();
      assertThat(incoming).isNotNull();
      assertThat(incoming.getOut()).isEqualTo(vertices[0]);
      assertThat(incoming.getIn()).isEqualTo(moved);
      assertThat(incoming.getString("dir")).isEqualTo("incoming");

      final Edge outgoing = movedVertex.getEdges(Vertex.DIRECTION.OUT, "Issue7148Pair").getFirstOrNull();
      assertThat(outgoing).isNotNull();
      assertThat(outgoing.getOut()).isEqualTo(moved);
      assertThat(outgoing.getIn()).isEqualTo(vertices[0]);
      assertThat(outgoing.getString("dir")).isEqualTo("outgoing");

      final Vertex peer = vertices[0].asVertex(true);
      assertThat(peer.countEdges(Vertex.DIRECTION.OUT, "Issue7148Pair")).isEqualTo(1);
      assertThat(peer.countEdges(Vertex.DIRECTION.IN, "Issue7148Pair")).isEqualTo(1);
    });
  }

  /**
   * Regression test for issue #7148.
   * <p>
   * {@code MOVE VERTEX ... TO BUCKET:} goes through the very same {@code moveTo()} as the {@code TO TYPE:} form, so
   * it reversed incoming edges in exactly the same way and needs its own coverage.
   */
  @Test
  void movingToAnotherBucketPreservesIncomingEdgeDirection() {
    final RID[] vertices = new RID[2];
    database.transaction(() -> {
      database.getSchema().createVertexType("Issue7148BucketSource");
      database.getSchema().createVertexType("Issue7148BucketTarget")
          .addBucket(database.getSchema().createBucket("Issue7148Bucket_extra"));
      database.getSchema().createEdgeType("Issue7148BucketEdge");

      final MutableVertex source = database.newVertex("Issue7148BucketSource");
      source.save();
      vertices[0] = source.getIdentity();

      final MutableVertex target = database.newVertex("Issue7148BucketTarget");
      target.save();
      vertices[1] = target.getIdentity();

      source.newEdge("Issue7148BucketEdge", target, "tag", "preserved").save();
    });

    database.setAutoTransaction(true);
    final RID moved;
    try (final ResultSet result = database.command("sql",
        "MOVE VERTEX " + vertices[1] + " TO BUCKET:Issue7148Bucket_extra")) {
      assertThat(result.hasNext()).isTrue();
      moved = result.next().getIdentity().orElseThrow();
      assertThat(result.hasNext()).isFalse();
    }
    assertThat(moved.getBucketId())
        .isEqualTo(database.getSchema().getBucketByName("Issue7148Bucket_extra").getFileId());

    database.transaction(() -> {
      final Vertex source = vertices[0].asVertex(true);
      final Edge edge = source.getEdges(Vertex.DIRECTION.OUT, "Issue7148BucketEdge").getFirstOrNull();
      assertThat(edge).isNotNull();
      assertThat(edge.getOut()).isEqualTo(vertices[0]);
      assertThat(edge.getIn()).isEqualTo(moved);
      assertThat(edge.getString("tag")).isEqualTo("preserved");

      final Vertex movedVertex = moved.asVertex(true);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.IN, "Issue7148BucketEdge")).isEqualTo(1);
      assertThat(movedVertex.countEdges(Vertex.DIRECTION.OUT, "Issue7148BucketEdge")).isZero();
    });
  }

  private RID moveVertexToType(final RID source, final String targetType) {
    database.setAutoTransaction(true);
    try (final ResultSet result = database.command("sql", "MOVE VERTEX " + source + " TO TYPE:" + targetType)) {
      assertThat(result.hasNext()).isTrue();
      final RID moved = result.next().getIdentity().orElseThrow();
      assertThat(result.hasNext()).isFalse();
      return moved;
    }
  }

  /**
   * Issue #14810: a source record that is not a vertex (an edge, a document) is refused with a client error before the SET,
   * MERGE, CONTENT or REMOVE of the statement is applied to it. It used to be passed through unmoved, and the update steps
   * then wrote to it: the statement answered success, moved nothing and changed the edge or wiped the document.
   */
  @Test
  void moveVertexRefusesAnEdgeOrADocumentAndLeavesItUnchanged() {
    final String vertexType = "testMoveNonVertexV";
    final String targetType = "testMoveNonVertexW";
    final String edgeType = "testMoveNonVertexE";
    final String documentType = "testMoveNonVertexD";
    database.getSchema().createVertexType(vertexType);
    database.getSchema().createVertexType(targetType);
    database.getSchema().createEdgeType(edgeType);
    database.getSchema().createDocumentType(documentType);
    database.setAutoTransaction(true);

    final String v1 = database.command("sql", "CREATE VERTEX " + vertexType + " SET k = 1").next().getIdentity().get().toString();
    final String v2 = database.command("sql", "CREATE VERTEX " + vertexType + " SET k = 2").next().getIdentity().get().toString();
    final String edge = database.command("sql", "CREATE EDGE " + edgeType + " FROM " + v1 + " TO " + v2 + " SET w = 1").next()
        .getIdentity().get().toString();
    final String document = database.command("sql", "INSERT INTO " + documentType + " SET k = 3").next().getIdentity().get()
        .toString();

    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX (SELECT FROM " + edgeType + ") TO TYPE:" + targetType + " SET w = 99")
        .close()).isInstanceOf(TypeMismatchException.class).hasMessageContaining(edge).hasMessageContaining("is not a vertex");
    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX " + edge + " TO TYPE:" + targetType + " MERGE {\"w\": 98}").close())
        .isInstanceOf(TypeMismatchException.class);
    assertThatThrownBy(
        () -> database.command("sql", "MOVE VERTEX (SELECT FROM " + documentType + ") TO TYPE:" + targetType + " CONTENT {\"gone\": true}")
            .close()).isInstanceOf(TypeMismatchException.class).hasMessageContaining(document).hasMessageContaining("is not a vertex");
    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX " + document + " TO BUCKET:" + database.getSchema().getType(targetType)
        .getBuckets(false).getFirst().getName() + " REMOVE k").close()).isInstanceOf(TypeMismatchException.class);

    try (final ResultSet rs = database.query("sql", "SELECT FROM " + edge)) {
      final Result read = rs.next();
      assertThat(read.getElement().get().getTypeName()).isEqualTo(edgeType);
      assertThat(read.<Integer>getProperty("w")).as("the edge kept its w").isEqualTo(1);
    }
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + document)) {
      final Result read = rs.next();
      assertThat(read.<Integer>getProperty("k")).as("the document kept its k").isEqualTo(3);
      assertThat(read.hasProperty("gone")).isFalse();
    }
    assertThat(countRecords(targetType)).isEqualTo(0);
    assertThat(countRecords(vertexType)).isEqualTo(2);
  }

  /**
   * Issue #14810: a source that mixes vertices and a record that is not a vertex fails as a whole. The vertex moved ahead of the
   * edge is rolled back with the statement's auto-transaction, so nothing is moved.
   */
  @Test
  void moveVertexOfAMixedSourceMovesNothing() {
    final String vertexType = "testMoveMixedV";
    final String targetType = "testMoveMixedW";
    final String edgeType = "testMoveMixedE";
    database.getSchema().createVertexType(vertexType);
    database.getSchema().createVertexType(targetType);
    database.getSchema().createEdgeType(edgeType);
    database.setAutoTransaction(true);

    // The edge does not touch the vertex moved ahead of it: moving a vertex re-creates its own edges under new RIDs
    final String v1 = database.command("sql", "CREATE VERTEX " + vertexType + " SET k = 1").next().getIdentity().get().toString();
    final String v2 = database.command("sql", "CREATE VERTEX " + vertexType + " SET k = 2").next().getIdentity().get().toString();
    final String v3 = database.command("sql", "CREATE VERTEX " + vertexType + " SET k = 3").next().getIdentity().get().toString();
    final String edge = database.command("sql", "CREATE EDGE " + edgeType + " FROM " + v2 + " TO " + v3).next().getIdentity().get()
        .toString();

    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX (SELECT FROM [" + v1 + ", " + edge + "]) TO TYPE:" + targetType + " SET moved = true")
        .close()).isInstanceOf(TypeMismatchException.class);
    assertThat(database.isTransactionActive()).isFalse();

    assertThat(countRecords(vertexType)).as("the vertex ahead of the edge was not moved").isEqualTo(3);
    assertThat(countRecords(targetType)).isEqualTo(0);
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + v1)) {
      assertThat(rs.next().hasProperty("moved")).isFalse();
    }
  }

  /**
   * Issue #14810: the refusal comes before the statement's operations run, so none of them reaches the record. A MERGE whose
   * payload is not a map would raise its own error if it ran first; inside a transaction the caller opened, the document is
   * read back unchanged in that same transaction, before any rollback could hide a write.
   */
  @Test
  void moveVertexRefusesANonVertexBeforeAnyOperationRuns() {
    final String targetType = "testMoveBeforeOpsW";
    final String documentType = "testMoveBeforeOpsD";
    database.getSchema().createVertexType(targetType);
    database.getSchema().createDocumentType(documentType);
    database.setAutoTransaction(true);

    final String document = database.command("sql", "INSERT INTO " + documentType + " SET k = 3").next().getIdentity().get()
        .toString();

    assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX " + document + " TO TYPE:" + targetType + " MERGE :payload",
        Map.of("payload", "x")).close()).isInstanceOf(TypeMismatchException.class).hasMessageContaining(document)
        .hasMessageContaining("is not a vertex");

    database.begin();
    try {
      assertThatThrownBy(() -> database.command("sql", "MOVE VERTEX " + document + " TO TYPE:" + targetType + " CONTENT {\"gone\": true}")
          .close()).isInstanceOf(TypeMismatchException.class).hasMessageContaining("is not a vertex");
      try (final ResultSet rs = database.query("sql", "SELECT FROM " + document)) {
        final Result read = rs.next();
        assertThat(read.<Integer>getProperty("k")).as("the document kept its k in the caller's transaction").isEqualTo(3);
        assertThat(read.hasProperty("gone")).isFalse();
      }
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(countRecords(targetType)).isEqualTo(0);
  }

  // ---- #15537: every vertex the source names when the statement starts is moved exactly once (the Halloween problem) ----

  /** The names of the vertices the action creates and deletes, in the order it does: a vertex moved once is in each list once. */
  private record Moves(List<Object> created, List<Object> deleted) {
  }

  private Moves movesOf(final Runnable action) {
    final Moves moves = new Moves(new ArrayList<>(), new ArrayList<>());
    final BeforeRecordCreateListener onCreate = record -> {
      if (record instanceof Vertex vertex)
        moves.created.add(vertex.get("name"));
      return true;
    };
    final BeforeRecordDeleteListener onDelete = record -> {
      if (record instanceof Vertex vertex)
        moves.deleted.add(vertex.get("name"));
      return true;
    };
    database.getEvents().registerListener(onCreate).registerListener(onDelete);
    try {
      action.run();
    } finally {
      database.getEvents().unregisterListener(onCreate).unregisterListener(onDelete);
    }
    return moves;
  }

  /** Runs the statement and returns how many rows it answered. */
  private int run(final String statement, final Object... args) {
    int rows = 0;
    try (final ResultSet rs = database.command("sql", statement, args)) {
      for (; rs.hasNext(); rs.next())
        ++rows;
    }
    return rows;
  }

  private List<Object> namesOf(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return rs.stream().map(r -> (Object) r.getProperty("name")).toList();
    }
  }

  /** A type of 3 buckets with {@code count} vertices named 0, 1, 2..., each with an edge to the next one, the last one to the first. */
  private void createRing(final String type, final int count) {
    run("CREATE VERTEX TYPE " + type + " BUCKETS 3");
    run("CREATE PROPERTY " + type + ".name INTEGER");
    run("CREATE EDGE TYPE " + type + "Edge");
    database.transaction(() -> {
      final List<MutableVertex> vertices = new ArrayList<>();
      for (int i = 0; i < count; i++)
        vertices.add(database.newVertex(type).set("name", i).save());
      for (int i = 0; i < count; i++)
        vertices.get(i).newEdge(type + "Edge", vertices.get((i + 1) % count), "seq", i);
    });
    database.setAutoTransaction(true);
  }

  /** Every vertex of the ring is there once and still has its edge to the next one. */
  private void assertRing(final String type, final int count) {
    final List<Object> names = IntStream.range(0, count).<Object>mapToObj(i -> i).toList();
    assertThat(namesOf("SELECT name FROM " + type + " ORDER BY name")).isEqualTo(names);
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type)) {
      while (rs.hasNext()) {
        final Vertex vertex = rs.next().getVertex().orElseThrow();
        final int name = vertex.getInteger("name");
        assertThat(vertex.countEdges(Vertex.DIRECTION.OUT, null)).as("out edges of " + name).isEqualTo(1);
        assertThat(vertex.countEdges(Vertex.DIRECTION.IN, null)).as("in edges of " + name).isEqualTo(1);
        assertThat(vertex.getVertices(Vertex.DIRECTION.OUT).iterator().next().getInteger("name")).isEqualTo((name + 1) % count);
        assertThat(vertex.getEdges(Vertex.DIRECTION.OUT).iterator().next().getInteger("seq")).isEqualTo(name);
      }
    }
    assertThat(countRecords(type + "Edge")).isEqualTo(count);
  }

  /** The reproduction of the issue: moving 'a' re-creates its edge to 'b', which brings the page 'a' lands on into the transaction. */
  @Test
  void aVertexMovedIntoABucketTheScanHasNotReachedIsMovedOnce() {
    run("CREATE VERTEX TYPE MoveOnce BUCKETS 3");
    run("CREATE EDGE TYPE MoveOnceEdge");
    final List<Bucket> buckets = database.getSchema().getType("MoveOnce").getBuckets(false);
    database.transaction(() -> {
      run("INSERT INTO BUCKET:" + buckets.get(0).getName() + " SET name = 'a'");
      run("INSERT INTO BUCKET:" + buckets.get(1).getName() + " SET name = 'b'");
      run("CREATE EDGE MoveOnceEdge FROM (SELECT FROM MoveOnce WHERE name = 'a') TO (SELECT FROM MoveOnce WHERE name = 'b')");
    });
    database.setAutoTransaction(true);

    final Moves moves = movesOf(() -> assertThat(
        run("MOVE VERTEX (SELECT FROM MoveOnce WHERE name = 'a') TO BUCKET:" + buckets.get(1).getName())).isEqualTo(1));

    assertThat(moves.created).containsExactly("a");
    assertThat(moves.deleted).containsExactly("a");
    assertThat(namesOf("SELECT out().name[0] AS name FROM MoveOnce WHERE name = 'a'")).containsExactly("b");
    assertThat(countRecords("MoveOnce")).isEqualTo(2);
    assertThat(countRecords("MoveOnceEdge")).isEqualTo(1);
  }

  /** Every vertex of a type moved inside it, each connected to others the statement moves too: by a scan, an index, an OR and in batches. */
  @Test
  void connectedVerticesMovedInsideTheirOwnTypeAreMovedOnce() {
    final int count = 250;
    createRing("MoveRing", count);
    run("CREATE INDEX ON MoveRing (name) NOTUNIQUE");
    final String bucket = database.getSchema().getType("MoveRing").getBuckets(false).get(1).getName();

    for (final String statement : new String[] { //
        "MOVE VERTEX (SELECT FROM MoveRing) TO TYPE:MoveRing", //
        "MOVE VERTEX (SELECT FROM MoveRing) TO TYPE:MoveRing BATCH 7", //
        "MOVE VERTEX (SELECT FROM MoveRing WHERE name >= 0) TO TYPE:MoveRing", //
        "MOVE VERTEX (SELECT FROM MoveRing WHERE name < 200 OR name > 100) TO TYPE:MoveRing BATCH 10", //
        "MOVE VERTEX (SELECT @rid FROM MoveRing) TO TYPE:MoveRing", //
        "MOVE VERTEX (SELECT FROM MoveRing) TO BUCKET:" + bucket }) {
      final Moves moves = movesOf(() -> assertThat(run(statement)).as(statement).isEqualTo(count));
      assertThat(moves.created).as(statement).hasSize(count).doesNotHaveDuplicates();
      assertThat(moves.deleted).as(statement).hasSize(count).doesNotHaveDuplicates();
      assertRing("MoveRing", count);
    }
  }

  /** A source that reads the target type through its super type. */
  @Test
  void aMoveFromASuperTypeToItsSubTypeMovesEachVertexOnce() {
    final int count = 100;
    createRing("MoveSuper", count);
    run("CREATE VERTEX TYPE MoveSub EXTENDS MoveSuper");

    final Moves moves = movesOf(() -> assertThat(run("MOVE VERTEX (SELECT FROM MoveSuper) TO TYPE:MoveSub")).isEqualTo(count));

    assertThat(moves.created).hasSize(count).doesNotHaveDuplicates();
    assertThat(countRecords("MoveSub")).isEqualTo(count);
    assertRing("MoveSuper", count);
  }

  /** The source walks the edge list the moves rewrite: no scan and no index reads the target, and every neighbour is still moved once. */
  @Test
  void theNeighboursOfAVertexAreMovedOnce() {
    final int count = 300;
    for (final String type : new String[] { "MoveHub", "MoveLeaf", "MoveLeafTarget" })
      run("CREATE VERTEX TYPE " + type);
    run("CREATE EDGE TYPE MoveHubEdge");
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("MoveHub").save();
      for (int i = 0; i < count; i++)
        hub.newEdge("MoveHubEdge", database.newVertex("MoveLeaf").set("name", i).save());
    });
    database.setAutoTransaction(true);

    for (final String statement : new String[] { //
        "MOVE VERTEX (SELECT expand(out('MoveHubEdge')) FROM MoveHub) TO TYPE:MoveLeafTarget", //
        "MOVE VERTEX (SELECT expand(out('MoveHubEdge')) FROM MoveHub) TO TYPE:MoveLeaf BATCH 10", //
        "MOVE VERTEX (SELECT FROM (TRAVERSE out('MoveHubEdge') FROM MoveHub)) TO TYPE:MoveLeafTarget" }) {
      final int expected = statement.contains("TRAVERSE") ? count + 1 : count;
      final Moves moves = movesOf(() -> assertThat(run(statement)).as(statement).isEqualTo(expected));
      assertThat(moves.created).as(statement).hasSize(expected).doesNotHaveDuplicates();
    }
    assertThat(countRecords("MoveHub") + countRecords("MoveLeaf")).isZero();
    assertThat(countRecords("MoveHubEdge")).isEqualTo(count);
  }

  /** The vertices are moved in the order of the source, which a CONTENT array gives its items by. */
  @Test
  void theOrderOfTheSourceIsKept() {
    createRing("MoveOrdered", 6);

    final Moves moves = movesOf(() -> run("MOVE VERTEX (SELECT FROM MoveOrdered ORDER BY name DESC LIMIT 3) TO TYPE:MoveOrdered CONTENT ?",
        List.of(Map.of("name", 15), Map.of("name", 14), Map.of("name", 13))));

    assertThat(moves.deleted).containsExactly(5, 4, 3);
    assertThat(moves.created).containsExactly(15, 14, 13);
  }

  /** A vertex the source returns more than once is moved once. */
  @Test
  void aVertexTheSourceReturnsTwiceIsMovedOnce() {
    createRing("MoveTwice", 4);

    final Moves moves = movesOf(() -> run("MOVE VERTEX (SELECT expand(both()) FROM MoveTwice) TO TYPE:MoveTwice BATCH 1"));

    assertThat(moves.created).hasSize(4).doesNotHaveDuplicates();
    assertRing("MoveTwice", 4);
  }

  /** A row that is not a record and names none is refused, and nothing is moved. */
  @Test
  void aRowThatNamesNoRecordIsRefused() {
    createRing("MoveNoRecord", 4);

    final Moves moves = movesOf(
        () -> assertThatThrownBy(() -> run("MOVE VERTEX (SELECT name FROM MoveNoRecord) TO TYPE:MoveNoRecord")).isInstanceOf(
            InvalidArgumentException.class).hasMessageContaining("is not a record"));

    assertThat(moves.deleted).isEmpty();
    assertRing("MoveNoRecord", 4);
  }

  /** The addresses the statement holds are charged to the heap budget of the queries, and given back when it ends, also when it fails. */
  @Test
  void theBarrierGivesItsHeapBack() {
    createRing("MoveHeap", 3_000);
    final long baseline = QueryHeapBudget.getReservedBytes();

    assertThat(run("MOVE VERTEX (SELECT FROM MoveHeap) TO TYPE:MoveHeap")).isEqualTo(3_000);
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);

    assertThatThrownBy(() -> run("MOVE VERTEX (SELECT FROM MoveHeapEdge) TO TYPE:MoveHeap")).isInstanceOf(TypeMismatchException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
    assertRing("MoveHeap", 3_000);
  }

  /** The SET reads the variables a LET of the source bound for the vertex being moved, not the ones of the last vertex of the source. */
  @Test
  void aSetReadsTheLetVariablesOfItsOwnVertex() {
    createRing("MoveLet", 5);
    run("CREATE VERTEX TYPE MoveLetTarget");
    // NULL FOR THE VERTEX 2: IT MUST NOT READ THE VALUE OF ANOTHER ONE
    database.transaction(() -> run("UPDATE MoveLet SET label = 'l' + name WHERE name <> 2"));

    for (final String source : new String[] { //
        "SELECT FROM MoveLet LET $x = label", //
        "SELECT FROM MoveLet LET $x = label ORDER BY name DESC", //
        "SELECT FROM (SELECT FROM MoveLet LET $x = label)", //
        "SELECT @rid FROM MoveLet LET $x = label" }) {
      database.begin();
      try {
        assertThat(run("MOVE VERTEX (" + source + ") TO TYPE:MoveLetTarget SET copied = $x, twice = $x")).as(source).isEqualTo(5);
        try (final ResultSet rs = database.query("sql", "SELECT FROM MoveLetTarget")) {
          while (rs.hasNext()) {
            final Result moved = rs.next();
            assertThat(moved.<String>getProperty("copied")).as(source).isEqualTo(moved.getProperty("label"));
          }
        }
      } finally {
        database.rollback();
      }
    }
    run("MOVE VERTEX (SELECT FROM MoveLet LET $n = (SELECT name FROM MoveLet WHERE name = $parent.$current.name)) "
        + "TO TYPE:MoveLetTarget SET copied = $n[0].name");
    try (final ResultSet rs = database.query("sql", "SELECT FROM MoveLetTarget")) {
      int rows = 0;
      for (; rs.hasNext(); ++rows) {
        final Result moved = rs.next();
        assertThat(moved.<Integer>getProperty("copied")).isEqualTo(moved.<Integer>getProperty("name"));
      }
      assertThat(rows).isEqualTo(5);
    }
  }

  /** An edge of a vertex ahead of it in the source is gone once that vertex is moved: it is refused all the same, not skipped. */
  @Test
  void anEdgeOfAVertexAheadOfItInTheSourceIsRefused() {
    createRing("MoveEdgeAhead", 3);
    final Vertex vertex;
    try (final ResultSet rs = database.query("sql", "SELECT FROM MoveEdgeAhead WHERE name = 0")) {
      vertex = rs.next().getVertex().orElseThrow();
    }
    final RID edge = vertex.getEdges(Vertex.DIRECTION.OUT).iterator().next().getIdentity();

    for (final String source : new String[] { "SELECT FROM [" + vertex.getIdentity() + "," + edge + "]",
        "SELECT @rid FROM [" + vertex.getIdentity() + "," + edge + "]" }) {
      final Moves moves = movesOf(
          () -> assertThatThrownBy(() -> run("MOVE VERTEX (" + source + ") TO TYPE:MoveEdgeAhead")).as(source)
              .isInstanceOf(TypeMismatchException.class).hasMessageContaining("edge " + edge));
      assertThat(moves.deleted).as("refused before the first move").isEmpty();
    }
    assertRing("MoveEdgeAhead", 3);
  }

  /** A projected {@code @rid} that names no stored record fails the statement before the first move, it is not skipped. */
  @Test
  void aProjectedRidOfAMissingRecordIsRefused() {
    createRing("MoveMissing", 3);
    final int bucketId = database.getSchema().getType("MoveMissing").getBuckets(false).getFirst().getFileId();

    final Moves moves = movesOf(() -> assertThatThrownBy(
        () -> run("MOVE VERTEX (SELECT ? AS `@rid`) TO TYPE:MoveMissing", database.newRID(bucketId, 1_000))).isInstanceOf(
        RecordNotFoundException.class));

    assertThat(moves.deleted).isEmpty();
    assertRing("MoveMissing", 3);
  }
}
