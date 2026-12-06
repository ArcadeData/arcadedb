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
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.engine.BucketIterator;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14615: the count push-downs that load a vertex by a RID they collected earlier (a scan, a materialized frontier,
 * an adjacency entry) failed the whole read-only count with a {@code RecordNotFoundException} (HTTP 404, never retried)
 * when a concurrent {@code DETACH DELETE} committed between the moment the RID was named and the moment it was loaded.
 * A vertex the statement no longer finds adds no path, as the type scan itself and {@code VertexPredicate} answer.
 * <p>
 * Each test is deterministic: a before-read listener deletes the vertex, from another thread and transaction that
 * commits, right when the count is about to load it. Every test runs without a Graph Analytical View, on the OLTP path
 * of the operator, which it asserts in the plan.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CountPushDownVanishedVertexTest extends TestHelper {
  private static final String PAIR_JOIN = "COUNT PAIR JOIN";
  private static final String TRIANGLES = "country-partitioned";
  private static final String STAR_JOIN = "COUNT STAR JOIN";
  private static final String ANTI_JOIN = "COUNT ANTI-JOIN CHAIN";

  private static final String PAIR_QUERY = "MATCH (left)-[:PROBE]->(right), "
      + "(left)<-[:ARM_1]-(build:Build)-[:ARM_2_FIRST]->(middle)-[:ARM_2_SECOND]->(right) RETURN count(*) AS c";

  private static final String TRIANGLE_QUERY =
      "MATCH (country:Country) MATCH (person1:Person)-[:IS_LOCATED_IN]->(city1:City)-[:IS_PART_OF]->(country) "
          + "MATCH (person2:Person)-[:IS_LOCATED_IN]->(city2:City)-[:IS_PART_OF]->(country) "
          + "MATCH (person3:Person)-[:IS_LOCATED_IN]->(city3:City)-[:IS_PART_OF]->(country) "
          + "MATCH (person1)-[:KNOWS]-(person2)-[:KNOWS]-(person3)-[:KNOWS]-(person1) RETURN count(*) AS c";

  private static final String STAR_QUERY = "MATCH (message:Message)-[:HAS_CREATOR]->(creator:Person)-[:KNOWS]->(friend:Person), "
      + "(message)-[:REPLY_OF]->(other:Message) RETURN count(*) AS c";

  private static final String ANTI_JOIN_RECURSIVE_QUERY =
      "MATCH (a:A)-[:L]->(b)-[:L]->(c:A) WHERE NOT (a)-[:L]->(c) AND a <> c RETURN count(*) AS c";

  private static final String ANTI_JOIN_OVERLAP_QUERY = "MATCH (tag1:Tag)<-[:HAS_TAG]-(message:Message)<-[:REPLY_OF]-(comment:Comment)"
      + "-[:HAS_TAG]->(tag2:Tag) WHERE NOT (comment)-[:HAS_TAG]->(tag1) AND tag1 <> tag2 RETURN count(*) AS c";

  /** A vertex a hop after the first one of an arm: the frontier the previous hop collected names it. */
  @Test
  void aPairJoinSkipsAnArmVertexDeletedAfterThePreviousHopReachedIt() {
    final RID[] rids = pairJoinGraph();
    assertThat(plan(PAIR_QUERY)).contains(PAIR_JOIN).contains("probe: PROBE");
    assertThat(count(PAIR_QUERY)).isEqualTo(2L);

    assertThat(countDeletingOnRead(PAIR_QUERY, rids[1], Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isEqualTo(1L);
    assertThat(count(PAIR_QUERY)).isEqualTo(1L);
  }

  /** The build vertex itself: the scan named it, the arm walk loads it again. */
  @Test
  void aPairJoinSkipsABuildVertexDeletedAfterTheScanNamedIt() {
    final RID[] rids = pairJoinGraph();
    assertThat(countDeletingOnRead(PAIR_QUERY, rids[0], Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isZero();
    assertThat(count(PAIR_QUERY)).isZero();
  }

  /** A city of a person with two cities: the multi-vertex step of the partition chain loads it. */
  @Test
  void aPartitionedTriangleCountSkipsAChainVertexOfSeveral() {
    final RID[] rids = triangleGraph();
    assertThat(plan(TRIANGLE_QUERY)).contains(TRIANGLES);
    assertThat(count(TRIANGLE_QUERY)).isEqualTo(12L);

    // person 1 keeps one path to the country instead of two
    assertThat(countDeletingOnRead(TRIANGLE_QUERY, rids[1], Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isEqualTo(6L);
    assertThat(count(TRIANGLE_QUERY)).isEqualTo(6L);
  }

  /** The only city of a person: the one-vertex fast path of the partition chain loads it. */
  @Test
  void aPartitionedTriangleCountSkipsTheOnlyChainVertex() {
    final RID[] rids = triangleGraph();
    // person 3 reaches no country any more, so no triangle is left
    assertThat(countDeletingOnRead(TRIANGLE_QUERY, rids[2], Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isZero();
    assertThat(count(TRIANGLE_QUERY)).isZero();
  }

  /** A person the partition pass scanned, loaded again to read its neighbours once the pass over all persons is over. */
  @Test
  void aPartitionedTriangleCountSkipsAPersonDeletedAfterThePartitionPass() {
    final RID[] rids = triangleGraph();
    assertThat(countDeletingOnRead(TRIANGLE_QUERY, rids[0], Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isZero();
    assertThat(count(TRIANGLE_QUERY)).isZero();
  }

  /**
   * The last person whose neighbours are read: the rows of the two others, read before the delete, still name it, and the
   * triangle through it must not be counted off them.
   */
  @Test
  void aPartitionedTriangleCountSkipsAPersonTheRowsReadBeforeTheDeleteStillName() {
    final RID[] rids = triangleGraph();
    assertThat(countDeletingOnRead(TRIANGLE_QUERY, rids[3], Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isZero();
    assertThat(count(TRIANGLE_QUERY)).isZero();
  }

  /**
   * The vertex a non-last hop of a multi-hop star arm reached. Under READ_COMMITTED the lookup reads nothing and the lazy
   * load of the vanished vertex answers an empty edge list; under REPEATABLE_READ the lookup loads it, and failed.
   */
  @Test
  void aStarJoinSkipsAVertexAMultiHopArmReached() {
    final RID creator = starGraph();
    assertThat(plan(STAR_QUERY)).contains(STAR_JOIN);
    assertThat(count(STAR_QUERY)).isEqualTo(1L);

    assertThat(countDeletingOnRead(STAR_QUERY, creator, Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ)).isZero();
    assertThat(count(STAR_QUERY)).isZero();
  }

  @Test
  void aStarJoinSkipsAVertexAMultiHopArmReachedUnderReadCommitted() {
    final RID creator = starGraph();
    assertThat(countDeletingOnRead(STAR_QUERY, creator, Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED)).isZero();
    assertThat(count(STAR_QUERY)).isZero();
  }

  /** The recursive anti-join walk (an unlabelled position) loads every vertex an adjacency entry names. */
  @Test
  void aRecursiveAntiJoinCountSkipsAVertexAnAdjacencyEntryNamed() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE EDGE TYPE L");
    final AtomicReference<RID> victim = new AtomicReference<>();
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("A").save();
      final MutableVertex b1 = database.newVertex("B").save();
      final MutableVertex b2 = database.newVertex("B").save();
      final MutableVertex c = database.newVertex("A").save();
      a.newEdge("L", b1);
      a.newEdge("L", b2);
      b1.newEdge("L", c);
      b2.newEdge("L", c);
      victim.set(b2.getIdentity());
    });
    assertThat(plan(ANTI_JOIN_RECURSIVE_QUERY)).contains(ANTI_JOIN);
    assertThat(count(ANTI_JOIN_RECURSIVE_QUERY)).isEqualTo(2L);

    assertThat(countDeletingOnRead(ANTI_JOIN_RECURSIVE_QUERY, victim.get(), Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED))
        .isEqualTo(1L);
    assertThat(count(ANTI_JOIN_RECURSIVE_QUERY)).isEqualTo(1L);
  }

  /** The LSQB Q8 shape loads the message each scanned comment replies to. */
  @Test
  void anOverlapAntiJoinCountSkipsAMessageDeletedAfterACommentNamedIt() {
    for (final String ddl : new String[] { "CREATE VERTEX TYPE Tag", "CREATE VERTEX TYPE Message", "CREATE VERTEX TYPE Post EXTENDS Message",
        "CREATE VERTEX TYPE Comment EXTENDS Message", "CREATE EDGE TYPE HAS_TAG", "CREATE EDGE TYPE REPLY_OF" })
      database.command("sql", ddl);
    final AtomicReference<RID> victim = new AtomicReference<>();
    // m has tags {a, b}; c1 replies to m with tags {b, c}; c2 replies to m with tags {a, b}
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Tag").save();
      final MutableVertex b = database.newVertex("Tag").save();
      final MutableVertex c = database.newVertex("Tag").save();
      final MutableVertex m = database.newVertex("Post").save();
      final MutableVertex c1 = database.newVertex("Comment").save();
      final MutableVertex c2 = database.newVertex("Comment").save();
      m.newEdge("HAS_TAG", a);
      m.newEdge("HAS_TAG", b);
      c1.newEdge("HAS_TAG", b);
      c1.newEdge("HAS_TAG", c);
      c2.newEdge("HAS_TAG", a);
      c2.newEdge("HAS_TAG", b);
      c1.newEdge("REPLY_OF", m);
      c2.newEdge("REPLY_OF", m);
      victim.set(m.getIdentity());
    });
    assertThat(plan(ANTI_JOIN_OVERLAP_QUERY)).contains(ANTI_JOIN);
    assertThat(count(ANTI_JOIN_OVERLAP_QUERY)).isEqualTo(2L);

    assertThat(countDeletingOnRead(ANTI_JOIN_OVERLAP_QUERY, victim.get(), Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED))
        .isZero();
    assertThat(count(ANTI_JOIN_OVERLAP_QUERY)).isZero();
  }

  /** @return the build vertex and the second of its two middle vertices */
  private RID[] pairJoinGraph() {
    for (final String type : new String[] { "Build", "Endpoint", "Intermediate" })
      database.getSchema().createVertexType(type);
    for (final String type : new String[] { "ARM_1", "ARM_2_FIRST", "ARM_2_SECOND", "PROBE" })
      database.getSchema().createEdgeType(type);
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final MutableVertex build = database.newVertex("Build").save();
      final MutableVertex left = database.newVertex("Endpoint").save();
      final MutableVertex right = database.newVertex("Endpoint").save();
      final MutableVertex middle1 = database.newVertex("Intermediate").save();
      final MutableVertex middle2 = database.newVertex("Intermediate").save();
      build.newEdge("ARM_1", left);
      build.newEdge("ARM_2_FIRST", middle1);
      build.newEdge("ARM_2_FIRST", middle2);
      middle1.newEdge("ARM_2_SECOND", right);
      middle2.newEdge("ARM_2_SECOND", right);
      left.newEdge("PROBE", right);
      // PROBE edges nothing builds on: walking PROBE as an arm hop now costs more than probing it, so the planner's split
      // of the cycle is the one whose second arm walks through the middle vertices
      for (int i = 0; i < 20; i++)
        database.newVertex("Endpoint").save().newEdge("PROBE", database.newVertex("Endpoint").save());
      rids[0] = build.getIdentity();
      rids[1] = middle2.getIdentity();
    });
    return rids;
  }

  /**
   * Three persons who all know each other, in one country: person 1 lives in two cities of it, person 2 in the first one,
   * person 3 in a third one.
   *
   * @return person 1, the second city of person 1, the only city of person 3, person 3
   */
  private RID[] triangleGraph() {
    // one bucket: the persons are scanned, and their neighbours read, in the order they were created
    database.getSchema().buildVertexType().withName("Person").withTotalBuckets(1).create();
    for (final String type : new String[] { "City", "Country" })
      database.getSchema().createVertexType(type);
    for (final String type : new String[] { "KNOWS", "IS_LOCATED_IN", "IS_PART_OF" })
      database.getSchema().createEdgeType(type);
    final RID[] rids = new RID[4];
    database.transaction(() -> {
      final MutableVertex country = database.newVertex("Country").save();
      final MutableVertex city1 = database.newVertex("City").save();
      final MutableVertex city2 = database.newVertex("City").save();
      final MutableVertex city3 = database.newVertex("City").save();
      for (final MutableVertex city : new MutableVertex[] { city1, city2, city3 })
        city.newEdge("IS_PART_OF", country);
      final MutableVertex person1 = database.newVertex("Person").save();
      final MutableVertex person2 = database.newVertex("Person").save();
      final MutableVertex person3 = database.newVertex("Person").save();
      person1.newEdge("IS_LOCATED_IN", city1);
      person1.newEdge("IS_LOCATED_IN", city2);
      person2.newEdge("IS_LOCATED_IN", city1);
      person3.newEdge("IS_LOCATED_IN", city3);
      person1.newEdge("KNOWS", person2);
      person2.newEdge("KNOWS", person3);
      person3.newEdge("KNOWS", person1);
      rids[0] = person1.getIdentity();
      rids[1] = city2.getIdentity();
      rids[2] = city3.getIdentity();
      rids[3] = person3.getIdentity();
    });
    return rids;
  }

  /** @return the creator of the only message with a reply, the vertex the first hop of the multi-hop arm reaches */
  private RID starGraph() {
    for (final String type : new String[] { "Message", "Person" })
      database.getSchema().createVertexType(type);
    for (final String type : new String[] { "HAS_CREATOR", "KNOWS", "REPLY_OF" })
      database.getSchema().createEdgeType(type);
    final AtomicReference<RID> creator = new AtomicReference<>();
    database.transaction(() -> {
      final MutableVertex message = database.newVertex("Message").save();
      final MutableVertex other = database.newVertex("Message").save();
      final MutableVertex person = database.newVertex("Person").save();
      final MutableVertex friend = database.newVertex("Person").save();
      message.newEdge("HAS_CREATOR", person);
      message.newEdge("REPLY_OF", other);
      person.newEdge("KNOWS", friend);
      creator.set(person.getIdentity());
    });
    return creator.get();
  }

  /**
   * Runs the count in a transaction of the given isolation; the first time this thread is about to load {@code victim} by its
   * RID, rather than meet it in a scan, another transaction detach-deletes it and commits first. A scan, the planner's
   * statistics included, reads the slot it is on and skips a record that is gone, so it is not the read under test.
   */
  private long countDeletingOnRead(final String query, final RID victim, final Database.TRANSACTION_ISOLATION_LEVEL isolation) {
    final Thread reader = Thread.currentThread();
    final AtomicBoolean deleted = new AtomicBoolean();
    final BeforeRecordReadListener listener = rid -> {
      if (Thread.currentThread() == reader && rid.equals(victim) && !deleted.get() && !isScan()) {
        deleteConcurrently(victim);
        deleted.set(true);
      }
      return true;
    };
    database.getEvents().registerListener(listener);
    final long result;
    try {
      database.begin(isolation);
      try (final ResultSet rs = database.query("opencypher", query)) {
        result = rs.next().<Number>getProperty("c").longValue();
      } finally {
        database.rollback();
      }
    } finally {
      database.getEvents().unregisterListener(listener);
    }
    assertThat(deleted.get()).as("the delete must have been interleaved with the count").isTrue();
    return result;
  }

  private static boolean isScan() {
    return StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getClassName().equals(BucketIterator.class.getName())));
  }

  private void deleteConcurrently(final RID victim) {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        // deleting a vertex deletes its edges: a DETACH DELETE
        database.transaction(() -> database.lookupByRID(victim, true).asVertex().delete());
      } catch (final Throwable t) {
        failure.set(t);
      }
    }, "detach-delete");
    writer.start();
    try {
      writer.join();
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    assertThat(failure.get()).isNull();
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
    }
  }
}
