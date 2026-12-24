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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A walk hands out the vertices and edges its adjacency entries name without reading them, and reads one only when a property of
 * it is asked for. A transaction that commits in between can delete it - the delete of a vertex removes the edges to it in the
 * same commit - and the read used to answer a {@link RecordNotFoundException}, which a retry does not absorb: the Cypher half of
 * issue #11713 ({@code MATCH (h)<-[:TRANSFERS]-(s) RETURN s.number} during {@code DETACH DELETE}s). A record reached through the
 * graph now answers the retryable {@link ConcurrentModificationException}; one looked up by the caller's own RID, or deleted by
 * the caller's own transaction, still answers that it is not found.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GraphReachedRecordConcurrentDeleteTest extends TestHelper {
  private static final long WAIT_S = 30;

  // THE ONE TEST THAT LEAVES A DANGLING ENTRY ON PURPOSE TURNS THE AFTER-TEST INTEGRITY CHECK OFF
  private boolean checkIntegrity = true;

  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return checkIntegrity;
  }

  @Test
  void vertexReachedThroughAnAdjacencyEntryAndDeletedConcurrentlyIsARetryableConflict() throws Exception {
    final RID[] rids = buildPair();
    database.begin();
    try {
      final Iterator<Vertex> walk = rids[0].asVertex(true).getVertices(Vertex.DIRECTION.IN, "TRANSFERS").iterator();
      final Vertex source = walk.next();
      assertThat(source.getIdentity()).isEqualTo(rids[1]);

      deleteInAnotherTransaction(rids[1]);

      assertThatThrownBy(() -> source.get("number")).isInstanceOf(ConcurrentModificationException.class)
          .hasCauseInstanceOf(RecordNotFoundException.class);
    } finally {
      database.rollback();
    }
  }

  @Test
  void endpointOfAnEdgeDeletedConcurrentlyIsARetryableConflict() throws Exception {
    final RID[] rids = buildPair();
    database.begin();
    try {
      final Iterator<Edge> walk = rids[0].asVertex(true).getEdges(Vertex.DIRECTION.IN, "TRANSFERS").iterator();
      final Vertex source = walk.next().getOutVertex();

      deleteInAnotherTransaction(rids[1]);

      assertThatThrownBy(() -> source.get("number")).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
  }

  /**
   * Under REPEATABLE_READ the lookup reads the record at once, so a concurrent delete fails there, before any mark is set. The
   * source is of another type than the hub, so its page is not one the transaction pinned by reading the hub: a pinned page would
   * serve it from the snapshot, which is the repeatable read working.
   */
  @Test
  void repeatableReadLookupOfAVertexDeletedConcurrentlyIsARetryableConflict() throws Exception {
    database.transaction(() -> {
      database.getSchema().createVertexType("Hub");
      database.getSchema().createVertexType("Source");
      database.getSchema().createEdgeType("TRANSFERS");
    });
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("Hub").set("number", 0).save();
      final MutableVertex source = database.newVertex("Source").set("number", 1).save();
      source.newEdge("TRANSFERS", hub);
      rids[0] = hub.getIdentity();
      rids[1] = source.getIdentity();
    });

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // THE ITERATOR HOLDS THE HEAD SEGMENT, AND SO THE ENTRY, BEFORE THE DELETE COMMITS
      final Iterator<Vertex> walk = rids[0].asVertex(true).getVertices(Vertex.DIRECTION.IN, "TRANSFERS").iterator();

      deleteInAnotherTransaction(rids[1]);

      assertThatThrownBy(walk::hasNext).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
  }

  /**
   * With no transaction, the endpoint of an edge a walk reached carries the walk's mark, not one taken when the endpoint is looked
   * up: only the endpoint record is deleted, after the walk, and the endpoint read is the conflict it is.
   */
  @Test
  void endpointOfAnEdgeReachedWithoutATransactionCarriesTheWalkMark() throws Exception {
    checkIntegrity = false;
    final RID[] rids = buildPair();
    final Edge edge = rids[0].asVertex(true).getEdges(Vertex.DIRECTION.IN, "TRANSFERS").iterator().next();

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.transaction(() -> database.getSchema().getBucketById(rids[1].getBucketId()).deleteRecord(rids[1]));
      } catch (final Throwable e) {
        failure.set(e);
      }
    }, "concurrent-deleter");
    writer.start();
    writer.join();
    assertThat(failure.get()).isNull();

    final Vertex source = edge.getOutVertex();
    assertThatThrownBy(() -> source.get("number")).isInstanceOf(ConcurrentModificationException.class);
  }

  @Test
  void sqlTraversalOfAVertexDeletedConcurrentlyIsARetryableConflict() throws Exception {
    final RID[] rids = buildPair();
    database.begin();
    try {
      final Vertex source;
      try (final ResultSet rs = database.query("sql", "SELECT expand(in('TRANSFERS')) FROM " + rids[0])) {
        source = rs.next().getVertex().orElseThrow();
      }

      deleteInAnotherTransaction(rids[1]);

      assertThatThrownBy(() -> source.get("number")).isInstanceOf(ConcurrentModificationException.class);
    } finally {
      database.rollback();
    }
  }

  @Test
  void recordLookedUpByItsRidStillAnswersNotFound() throws Exception {
    final RID[] rids = buildPair();
    database.begin();
    try {
      final Document lazy = (Document) database.lookupByRID(rids[1], false);

      deleteInAnotherTransaction(rids[1]);

      // THE CALLER NAMED THE RID: A RECORD THAT IS NOT THERE IS THE ANSWER, NOT A CONFLICT TO RETRY
      assertThatThrownBy(() -> lazy.get("number")).isInstanceOf(RecordNotFoundException.class);
    } finally {
      database.rollback();
    }
  }

  /**
   * A reference that was dangling before the walk read it - the record removed without the edge - is not a conflict: nothing
   * committed since, and the read answers that the record is not found, which is what the checks and the walks that skip a
   * dangling entry rely on.
   */
  @Test
  void danglingReferenceStillAnswersNotFound() {
    checkIntegrity = false;
    final RID[] rids = buildPair();
    database.transaction(() -> database.getSchema().getBucketById(rids[1].getBucketId()).deleteRecord(rids[1]));

    database.begin();
    try {
      final Vertex source = rids[0].asVertex(true).getVertices(Vertex.DIRECTION.IN, "TRANSFERS").iterator().next();
      assertThatThrownBy(() -> source.get("number")).isInstanceOf(RecordNotFoundException.class);
    } finally {
      database.rollback();
    }
  }

  @Test
  void vertexDeletedByTheOwnTransactionStillAnswersNotFound() {
    final RID[] rids = buildPair();
    database.begin();
    try {
      final Vertex source = rids[0].asVertex(true).getVertices(Vertex.DIRECTION.IN, "TRANSFERS").iterator().next();
      rids[1].asVertex(true).delete();

      assertThatThrownBy(() -> source.get("number")).isInstanceOf(RecordNotFoundException.class);
    } finally {
      database.rollback();
    }
  }

  /** The 16-bit mark never reads as "not marked" and folds 65535 commits apart onto the same value, as its Javadoc says. */
  @Test
  void commitMarkIsNeverZeroAndWrapsEvery65535Commits() {
    assertThat((int) ImmutableDocument.commitMark(0)).isEqualTo(1);
    assertThat((int) ImmutableDocument.commitMark(65534)).isEqualTo(65535);
    assertThat((int) ImmutableDocument.commitMark(65535)).isEqualTo(1);
    assertThat(ImmutableDocument.commitMark(Long.MAX_VALUE)).isNotEqualTo((char) 0);
    for (long published = 0; published < 200_000; published += 997)
      assertThat(ImmutableDocument.commitMark(published)).isNotEqualTo((char) 0)
          .isEqualTo(ImmutableDocument.commitMark(published + 65535));
    assertThat(ImmutableDocument.commitMark(41)).isNotEqualTo(ImmutableDocument.commitMark(42));
  }

  /** The hub and one source vertex with an edge into it. */
  private RID[] buildPair() {
    database.transaction(() -> {
      database.getSchema().createVertexType("Account");
      database.getSchema().createEdgeType("TRANSFERS");
    });
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("Account").set("number", 0).save();
      final MutableVertex source = database.newVertex("Account").set("number", 1).save();
      source.newEdge("TRANSFERS", hub);
      rids[0] = hub.getIdentity();
      rids[1] = source.getIdentity();
    });
    return rids;
  }

  private void deleteInAnotherTransaction(final RID vertex) throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.transaction(() -> vertex.asVertex(true).delete());
      } catch (final Throwable e) {
        failure.set(e);
      }
    }, "concurrent-deleter");
    writer.start();
    writer.join();
    if (failure.get() != null)
      throw new AssertionError("the concurrent delete failed", failure.get());
  }

  // Regression: #15007
  /**
   * Regression for #15007: a write that names a vertex by a RID it read (a Cypher label write re-creating the relationships of the
   * vertex it moves names the vertex at the other end of each by the RID in the edge list) asks the commit to refuse it when that
   * vertex was deleted after the transaction began: its RID can hold another vertex by then. The commit, and not the statement,
   * decides, since the delete can commit after the read.
   */
  @Test
  void aVertexDeletedAfterTheTransactionBeganRefusesTheCommit() throws Exception {
    createRidReuseTypes();
    final RID neighbour = newVertex("neighbour");

    final Throwable failure = interleave(() -> require(neighbour),
        () -> database.transaction(() -> database.lookupByRID(neighbour, false).delete()));

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertThat(count()).as("the transaction wrote nothing").isZero();
  }

  // Regression: #15007
  @Test
  void aVertexDeletedAndItsRidTakenByAnotherAfterTheTransactionBeganRefusesTheCommit() throws Exception {
    createRidReuseTypes();
    final RID neighbour = newVertex("neighbour");
    final AtomicReference<RID> replacement = new AtomicReference<>();

    final Throwable failure = interleave(() -> require(neighbour), () -> {
      database.transaction(() -> database.lookupByRID(neighbour, false).delete());
      replacement.set(newVertex("neighbour"));
    });

    assertThat(replacement.get()).as("the new vertex reuses the RID of the deleted one").isEqualTo(neighbour);
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertThat(count()).as("the transaction wrote nothing").isZero();
  }

  // Regression: #15007
  @Test
  void aVertexLeftAloneCommits() throws Exception {
    createRidReuseTypes();
    final RID neighbour = newVertex("neighbour");
    final RID other = newVertex("other");

    final Throwable failure = interleave(() -> require(neighbour),
        () -> database.transaction(() -> database.lookupByRID(other, false).delete()));

    assertThat(failure).isNull();
    assertThat(count()).isEqualTo(1L);
  }

  // Regression: #15007
  @Test
  void aVertexDeletedBeforeTheTransactionBeganCommits() throws Exception {
    createRidReuseTypes();
    final RID neighbour = newVertex("neighbour");
    database.transaction(() -> database.lookupByRID(neighbour, false).delete());

    final Throwable failure = interleave(() -> require(neighbour), () -> {
    });

    assertThat(failure).isNull();
    assertThat(count()).isEqualTo(1L);
  }

  // Regression: #15359
  /**
   * Regression for #15359: the delete of a vertex is published before the deleting commit records it for the check of #15007
   * ({@code TransactionManager.recordsDeleted}), while it still holds the lock of the vertex's bucket. A transaction that named the
   * vertex by its RID but writes nothing in that bucket used to take no lock on it, so its commit could run the check in that window,
   * find nothing recorded, and commit the relationship to the RID of a vertex that is gone (a Cypher label write then left a self
   * loop). The commit now locks the bucket of every vertex it named, so it waits for the delete to be recorded and is refused.
   */
  @Test
  void aVertexDeletedByACommitStillRecordingItsDeletesRefusesTheCommit() throws Exception {
    createRidReuseTypes();
    final RID neighbour = newVertex("neighbour");

    final CountDownLatch firstStarted = new CountDownLatch(1);
    final CountDownLatch deletePublished = new CountDownLatch(1);
    final CountDownLatch releaseDelete = new CountDownLatch(1);
    final CountDownLatch commitFirst = new CountDownLatch(1);
    final AtomicReference<Throwable> firstFailure = new AtomicReference<>();
    final AtomicReference<Throwable> deleteFailure = new AtomicReference<>();

    final Thread first = new Thread(() -> {
      try {
        database.begin();
        try {
          require(neighbour);
        } finally {
          firstStarted.countDown();
        }
        if (!commitFirst.await(WAIT_S, TimeUnit.SECONDS))
          throw new IllegalStateException("the delete was not published within " + WAIT_S + "s");
        database.commit();
      } catch (final Throwable e) {
        firstFailure.set(e);
        if (database.isTransactionActive())
          database.rollback();
      }
    }, "first");

    final Thread deleter = new Thread(() -> {
      try {
        database.transaction(() -> database.lookupByRID(neighbour, false).delete());
      } catch (final Throwable e) {
        deleteFailure.set(e);
      }
    }, "deleter");

    // The deleting commit stops after publishing its pages and before recording its deletes, with its file locks held
    FailPoints.arm(FailPoints.COMMIT_AFTER_PUBLISH, point -> {
      if (Thread.currentThread() != deleter)
        return;
      deletePublished.countDown();
      try {
        if (!releaseDelete.await(WAIT_S, TimeUnit.SECONDS))
          throw new IllegalStateException("the delete was not released within " + WAIT_S + "s");
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    try {
      first.start();
      assertThat(firstStarted.await(WAIT_S, TimeUnit.SECONDS)).as("the first transaction began before the delete").isTrue();
      deleter.start();
      assertThat(deletePublished.await(WAIT_S, TimeUnit.SECONDS)).as("the delete was published").isTrue();

      // The first commit runs while the delete is published but not yet recorded. With the bucket locked it cannot get past the lock
      // until the delete is released; without it, it commits in this window. The delete is released only once the commit has either
      // finished (the lock is missing) or is parked inside commit() (waiting for the lock), never on a timed guess
      commitFirst.countDown();
      awaitFinishedOrParkedInCommit(first);
    } finally {
      releaseDelete.countDown();
      first.join(TimeUnit.SECONDS.toMillis(WAIT_S));
      deleter.join(TimeUnit.SECONDS.toMillis(WAIT_S));
      FailPoints.disarm(FailPoints.COMMIT_AFTER_PUBLISH);
    }

    assertThat(first.isAlive()).as("the first transaction finished").isFalse();
    assertThat(deleter.isAlive()).as("the delete finished").isFalse();
    assertThat(deleteFailure.get()).as("the delete committed").isNull();
    assertThat(firstFailure.get()).as("a commit that names a vertex whose delete is being recorded is refused")
        .isInstanceOf(ConcurrentModificationException.class);
    assertThat(count()).as("the transaction wrote nothing").isZero();
  }

  /**
   * Waits until the thread has ended or is parked inside a commit(), which is where it waits for a bucket lock held by another
   * thread. The bound only keeps a hang from lasting forever: no assertion rests on it.
   */
  private static void awaitFinishedOrParkedInCommit(final Thread thread) throws InterruptedException {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_S);
    while (thread.isAlive() && System.nanoTime() < deadline) {
      if (thread.getState() != Thread.State.RUNNABLE)
        for (final StackTraceElement frame : thread.getStackTrace())
          if (frame.getMethodName().equals("commit"))
            return;
      Thread.sleep(1);
    }
  }

  /** Names the vertex as the transaction's write would, and writes something of its own so there is a commit to refuse. */
  private void require(final RID neighbour) {
    ((DatabaseInternal) database).getTransaction().requireVertexNotDeletedSinceBegin(neighbour);
    database.newDocument("W").set("name", "written").save();
  }

  /**
   * Runs {@code first} in a transaction on another thread, then {@code second} on this one, then commits the first.
   *
   * @return what the first transaction failed with, or null
   */
  private Throwable interleave(final Runnable first, final Runnable second) throws Exception {
    final CountDownLatch firstStarted = new CountDownLatch(1);
    final CountDownLatch secondCommitted = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    final Thread thread = new Thread(() -> {
      try {
        database.begin();
        try {
          first.run();
        } finally {
          firstStarted.countDown();
        }
        if (!secondCommitted.await(WAIT_S, TimeUnit.SECONDS))
          throw new IllegalStateException("the second step did not finish within " + WAIT_S + "s");
        database.commit();
      } catch (final Throwable e) {
        failure.set(e);
        if (database.isTransactionActive())
          database.rollback();
      }
    }, "first");
    thread.start();
    assertThat(firstStarted.await(WAIT_S, TimeUnit.SECONDS)).as("the first transaction started").isTrue();
    try {
      second.run();
    } finally {
      secondCommitted.countDown();
      thread.join(TimeUnit.SECONDS.toMillis(WAIT_S));
      assertThat(thread.isAlive()).as("the first transaction finished").isFalse();
    }
    return failure.get();
  }

  private RID newVertex(final String name) {
    final AtomicReference<RID> rid = new AtomicReference<>();
    database.transaction(() -> rid.set(database.newVertex("V").set("name", name).save().getIdentity()));
    return rid.get();
  }

  /** The vertices the first transaction wrote, counted by a query rather than read from the bucket record counter. */
  private long count() {
    try (final ResultSet result = database.query("sql", "SELECT count(@rid) AS c FROM W")) {
      return result.next().<Number>getProperty("c").longValue();
    }
  }

  /** The fixture of the #15007 tests: what the transaction writes goes to W, so its insert does not hold the slot the deleted vertex frees. */
  private void createRidReuseTypes() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V", 1).createProperty("name", Type.STRING);
      database.getSchema().createDocumentType("W", 1);
    });
  }
}
