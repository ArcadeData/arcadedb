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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the commit of an edge list change that a concurrent commit reached first: an append replayed onto a
 * chunk slot or a vertex RID another transaction reused after a delete is refused with a retryable conflict, a head chunk on
 * a page the transaction already holds a copy of is found without waiting, and concurrent writers between shared vertices
 * lose no relationship.
 */
class EdgeListConcurrentCommitTest extends TestHelper {
  /*
   * Issue #11591: a transaction appended an edge to the incoming edge list of a vertex that a concurrent transaction then deleted,
   * and a third transaction gave another vertex its first incoming edge list chunk in the slot the deleted chunk had freed. The
   * commit replayed the append onto whatever chunk the slot held by then, so the edge was committed pointing at the deleted vertex
   * and listed in the incoming edges of the other one. The commit must refuse it with a retryable conflict instead.
   */
  // Regression: #11591
  @Test
  void anEdgeToAVertexDeletedWhileItWasAppendedIsRefusedWhenItsChunkSlotIsReused() throws Exception {
    assertDanglingEdgeRefused(false);
  }

  // Regression: #11591
  @Test
  void aLightweightEdgeToAVertexDeletedWhileItWasAppendedIsRefusedWhenItsChunkSlotIsReused() throws Exception {
    assertDanglingEdgeRefused(true);
  }

  // Regression: #11591
  /** The merge the check guards keeps working: a concurrent append to the same chunk of a vertex still alive. */
  @Test
  void anAppendToTheChunkOfALiveVertexIsStillMerged() throws Exception {
    final List<RID> k = createGraph(false);
    final long mergesBefore = ((DatabaseInternal) database).getPageManager().getStats().edgeAppendMerges;

    final Throwable failure = appendWhile(k.get(1), k.get(6),
        () -> database.transaction(() -> vertex(k.get(3)).newEdge("E", vertex(k.get(6)))));

    assertThat(failure).isNull();
    assertThat(((DatabaseInternal) database).getPageManager().getStats().edgeAppendMerges).isGreaterThan(mergesBefore);
    database.transaction(
        () -> assertThat(neighbours(k.get(6), Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(k.get(1), k.get(2), k.get(3)));
  }

  // Regression: #11591
  /** And on a super-node, whose chunks the check finds through the stripe directory. */
  @Test
  void anAppendToAStripeChunkOfALiveSuperNodeIsStillMerged() throws Exception {
    final int savedThreshold = GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.getValueAsInteger();
    GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(256);
    try {
      final List<RID> k = createGraph(false);
      final RID hub = k.get(6);
      for (int i = 0; i < 600; i++) {
        final String key = "s" + i;
        database.transaction(() -> database.newVertex("T").set("k", key).save().newEdge("E", vertex(hub)));
      }
      // the chunk of the stripe k2 hashes to, with room left for the two appends below
      database.transaction(() -> vertex(k.get(2)).newEdge("E", vertex(hub)));
      database.transaction(() -> assertThat(database.lookupByRID(((VertexInternal) vertex(hub)).getInEdgesHeadChunk(), true))
          .as("the hub must have been promoted to a super-node").isInstanceOf(StripeDirectory.class));
      final long mergesBefore = ((DatabaseInternal) database).getPageManager().getStats().edgeAppendMerges;

      final Throwable failure = appendWhile(k.get(2), hub, () -> database.transaction(() -> vertex(k.get(2)).newEdge("E", vertex(hub))));

      assertThat(failure).isNull();
      // one merge for the outgoing chunk of k2, one for the stripe chunk of the hub
      assertThat(((DatabaseInternal) database).getPageManager().getStats().edgeAppendMerges).isGreaterThanOrEqualTo(mergesBefore + 2);
      database.transaction(() -> {
        assertThat(vertex(hub).countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(604);
        assertThat(vertex(k.get(2)).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(4);
      });
    } finally {
      GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(savedThreshold);
    }
  }

  /*
   * Issue #15840: the transaction first deletes another relationship of the source, which poisons the edge-list page, then
   * moves the relationship to a vertex a concurrent transaction deletes, whose freed chunk slot the first incoming chunk of
   * another vertex takes. The poisoned page is committed by the slot merge, which compares bytes the two chunks can share, and
   * neither it nor the head merge asks whether the vertex appended to was deleted since the transaction began: the moved
   * relationship committed pointing at the deleted vertex, listed in the incoming edges of the other one. The commit must
   * refuse it with a retryable conflict instead.
   */
  // Regression: #15840
  @Test
  void aMovedRelationshipToAVertexDeletedConcurrentlyIsRefused() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID c = newVertex("c");
    final RID d = newVertex("d");
    final RID e = newVertex("e");
    database.transaction(() -> vertex(a).newEdge("E", vertex(e)));
    database.transaction(() -> vertex(d).newEdge("E", vertex(b)));

    final Throwable failure = interleave(() -> {
      vertex(a).getEdges(Vertex.DIRECTION.OUT, "E").iterator().next().delete();
      vertex(a).newEdge("E", vertex(b));
    }, () -> {
      database.transaction(() -> vertex(b).delete());
      database.transaction(() -> vertex(d).newEdge("E", vertex(c)));
    });

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class);
    database.transaction(() -> {
      assertThat(neighbours(c, Vertex.DIRECTION.IN)).containsExactly(d);
      assertThat(neighbours(a, Vertex.DIRECTION.OUT)).containsExactly(e);
    });
  }

  /*
   * Issue #15840, the other case: under REPEATABLE_READ the transaction still sees the vertex a concurrent transaction
   * deleted, and appends to its edge-list chunk only after the delete committed, so the chunk page it pins is current and no
   * page conflict sends the commit through the rebase that asks whether the owner was deleted. The relationship committed
   * pointing at the deleted vertex. The commit must refuse it with a retryable conflict instead.
   */
  // Regression: #15840
  @Test
  void aRelationshipCreatedAfterAConcurrentDeleteUnderRepeatableReadIsRefused() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID c = newVertex("c");
    final RID d = newVertex("d");
    database.transaction(() -> vertex(d).newEdge("E", vertex(b)));

    // the transaction reads a vertex of the type first, which pins the page b is on, so it still sees b after the delete
    final Throwable failure = interleaveHeldPage(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ,
        () -> vertex(a).getString("name"), () -> {
          database.transaction(() -> vertex(b).delete());
          database.transaction(() -> vertex(d).newEdge("E", vertex(c)));
        }, () -> vertex(a).newEdge("E", vertex(b)));

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class);
    database.transaction(() -> {
      assertThat(neighbours(c, Vertex.DIRECTION.IN)).containsExactly(d);
      assertThat(neighbours(a, Vertex.DIRECTION.OUT)).isEmpty();
    });
  }

  /*
   * Issue #15840 with the edge-append merge off: the append is not tracked, so it is the owner named at append time that the
   * commit must ask about. Same interleaving as the REPEATABLE_READ case above.
   */
  // Regression: #15840
  @Test
  void aRelationshipCreatedAfterAConcurrentDeleteWithTheAppendMergeOffIsRefused() throws Exception {
    final boolean savedEdgeMerge = GlobalConfiguration.GRAPH_EDGE_APPEND_MERGE.getValueAsBoolean();
    GlobalConfiguration.GRAPH_EDGE_APPEND_MERGE.setValue(false);
    try {
      createSingleBucketGraph();
      final RID a = newVertex("a");
      final RID b = newVertex("b");
      final RID c = newVertex("c");
      final RID d = newVertex("d");
      database.transaction(() -> vertex(d).newEdge("E", vertex(b)));

      final Throwable failure = interleaveHeldPage(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ,
          () -> vertex(a).getString("name"), () -> {
            database.transaction(() -> vertex(b).delete());
            database.transaction(() -> vertex(d).newEdge("E", vertex(c)));
          }, () -> vertex(a).newEdge("E", vertex(b)));

      assertThat(failure).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class);
      database.transaction(() -> {
        assertThat(neighbours(c, Vertex.DIRECTION.IN)).containsExactly(d);
        assertThat(neighbours(a, Vertex.DIRECTION.OUT)).isEmpty();
      });
    } finally {
      GlobalConfiguration.GRAPH_EDGE_APPEND_MERGE.setValue(savedEdgeMerge);
    }
  }

  // Regression: #15840
  /** The check refuses only a deleted owner: an append to a vertex still alive commits (default merge setting). */
  @Test
  void aRelationshipToALiveVertexStillCommits() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID d = newVertex("d");
    database.transaction(() -> vertex(d).newEdge("E", vertex(b)));

    final Throwable failure = interleave(() -> vertex(a).newEdge("E", vertex(b)),
        () -> database.transaction(() -> vertex(d).newEdge("E", vertex(b))));

    assertThat(failure).isNull();
    // d -> b was committed before the interleaving and again inside it, so d appears twice
    database.transaction(() -> assertThat(neighbours(b, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(a, d, d));
  }

  // Regression: #15840
  /** The batch form of the append (the async API uses it) writes the chunk as a rewrite, so no append is tracked for the commit. */
  @Test
  void aBatchOfRelationshipsFromAVertexDeletedConcurrentlyIsRefused() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID c = newVertex("c");
    final RID d = newVertex("d");
    final RID chunk = edgeAndOutHead(b, d);
    final AtomicReference<RID> reusedChunk = new AtomicReference<>();

    final Throwable failure = interleaveHeldPage(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ,
        () -> vertex(a).getString("name"), () -> {
          database.transaction(() -> vertex(b).delete());
          reusedChunk.set(edgeAndOutHead(c, d));
        }, () -> ((DatabaseInternal) database).getGraphEngine().newEdges((VertexInternal) vertex(b),
            List.of(new GraphEngine.CreateEdgeOperation("E", a, new Object[0])), true));

    assertThat(reusedChunk.get()).as("the first chunk of c takes the slot of the one of b").isEqualTo(chunk);
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class);
    database.transaction(() -> {
      assertThat(neighbours(c, Vertex.DIRECTION.OUT)).containsExactly(d);
      assertThat(neighbours(a, Vertex.DIRECTION.IN)).isEmpty();
    });
  }

  // Regression: #15840
  /** What a failed statement appended is taken back with it, so a vertex only that statement named does not refuse the commit. */
  @Test
  void aVertexOnlyAFailedStatementAppendedToDoesNotRefuseTheCommit() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID c = newVertex("c");
    final RID d = newVertex("d");
    database.transaction(() -> {
      vertex(a).newEdge("E", vertex(d));
      vertex(d).newEdge("E", vertex(b));
    });

    final Throwable failure = interleave(() -> {
      vertex(c).modify().set("name", "changed").save();
      // the relationship to b is appended before the target that does not exist fails the statement
      assertThatThrownBy(
          () -> database.command("sql", "CREATE EDGE E FROM " + a + " TO [" + b + ", #99:99999]").close()).isInstanceOf(
          RuntimeException.class);
    }, () -> database.transaction(() -> vertex(b).delete()));

    assertThat(failure).isNull();
    database.transaction(() -> {
      assertThat(vertex(c).getString("name")).isEqualTo("changed");
      assertThat(neighbours(a, Vertex.DIRECTION.OUT)).containsExactly(d);
    });
  }

  // Regression: #15840
  /** An earlier statement's append still counts after a later statement naming the same vertex is taken back. */
  @Test
  void aVertexAppendedToBeforeAFailedStatementStillRefusesTheCommit() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID c = newVertex("c");
    final RID d = newVertex("d");
    database.transaction(() -> {
      vertex(a).newEdge("E", vertex(d));
      vertex(d).newEdge("E", vertex(b));
    });

    final Throwable failure = interleave(() -> {
      database.command("sql", "CREATE EDGE E FROM " + a + " TO " + b).close();
      assertThatThrownBy(
          () -> database.command("sql", "CREATE EDGE E FROM " + a + " TO [" + b + ", #99:99999]").close()).isInstanceOf(
          RuntimeException.class);
    }, () -> {
      database.transaction(() -> vertex(b).delete());
      database.transaction(() -> vertex(d).newEdge("E", vertex(c)));
    });

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class);
    database.transaction(() -> {
      assertThat(neighbours(c, Vertex.DIRECTION.IN)).containsExactly(d);
      assertThat(neighbours(a, Vertex.DIRECTION.OUT)).containsExactly(d);
    });
  }

  // Regression: #15840
  /**
   * The check does not widen the locks of the commit: an append that leaves the vertex record alone commits while another
   * transaction holds the vertex bucket, also on a page that cannot be merged. Locking it would serialize the writers of a hub.
   */
  @Test
  void anAppendOnAPageThatCannotBeMergedDoesNotLockTheVertexBucket() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID d = newVertex("d");
    final RID e = newVertex("e");
    // two relationships on each side of the one deleted below, so no chunk is emptied and no vertex is rewritten
    database.transaction(() -> {
      vertex(a).newEdge("E", vertex(e));
      vertex(a).newEdge("E", vertex(d));
      vertex(d).newEdge("E", vertex(e));
      vertex(d).newEdge("E", vertex(b));
    });

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.transaction(() -> {
          for (final Edge edge : vertex(a).getEdges(Vertex.DIRECTION.OUT, "E"))
            if (edge.getIn().equals(e))
              edge.delete();
          vertex(a).newEdge("E", vertex(b));
        }, false, 1);
      } catch (final Throwable t) {
        failure.set(t);
      }
    }, "writer");

    // the vertex file alone: an explicit lock of the bucket takes its edge-list files too
    final TransactionManager manager = ((DatabaseInternal) database).getTransactionManager();
    final List<Integer> vertexFile = List.of(b.getBucketId());
    final Object holder = new Object();
    assertThat(manager.tryLockFiles(vertexFile, TimeUnit.SECONDS.toMillis(WAIT_S), holder)).isNotEmpty();
    try {
      writer.start();
      writer.join(TimeUnit.SECONDS.toMillis(WAIT_S));
      assertThat(writer.isAlive()).as("the writer finished while the vertex file was locked").isFalse();
    } finally {
      manager.unlockFilesInOrder(vertexFile, holder);
      writer.join(TimeUnit.SECONDS.toMillis(WAIT_S));
    }

    assertThat(failure.get()).isNull();
    database.transaction(() -> assertThat(neighbours(a, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(d, b));
  }

  private void assertDanglingEdgeRefused(final boolean lightweight) throws Exception {
    final List<RID> k = createGraph(lightweight);
    final RID deletedChunk = compute(() -> ((VertexInternal) vertex(k.get(6))).getInEdgesHeadChunk());

    final Throwable failure = appendWhile(k.get(1), k.get(6), () -> {
      database.transaction(() -> vertex(k.get(6)).delete());
      database.transaction(() -> vertex(k.get(2)).newEdge("E", vertex(k.get(7))));
    });

    assertThat(compute(() -> ((VertexInternal) vertex(k.get(7))).getInEdgesHeadChunk()))
        .as("the first incoming chunk of k7 took the slot of the chunk freed with k6, which is the case of the issue")
        .isEqualTo(deletedChunk);
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class).isInstanceOf(NeedRetryException.class);
    database.transaction(() -> {
      assertThat(neighbours(k.get(7), Vertex.DIRECTION.IN)).containsExactly(k.get(2));
      assertThat(neighbours(k.get(1), Vertex.DIRECTION.OUT)).isEmpty();
      assertThat(vertex(k.get(1)).countEdges(Vertex.DIRECTION.OUT, "E")).isZero();
    });
  }

  /** Vertices k0..k9 and the edge k2 -> k6, which gives k6 an incoming chunk with room left for a plain append. */
  private List<RID> createGraph(final boolean lightweight) {
    database.transaction(() -> {
      database.getSchema().createVertexType("T", 1).createProperty("k", Type.STRING);
      database.getSchema().buildEdgeType().withName("E").withTotalBuckets(1).withLightweight(lightweight).create();
    });
    final List<RID> k = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      final String key = "k" + i;
      k.add(compute(() -> database.newVertex("T").set("k", key).save().getIdentity()));
    }
    database.transaction(() -> vertex(k.get(2)).newEdge("E", vertex(k.get(6))));
    return k;
  }

  /**
   * Creates {@code from -> to} in a transaction that commits after {@code meanwhile} ran its own transactions, and returns what
   * the commit threw, or null.
   */
  private Throwable appendWhile(final RID from, final RID to, final Runnable meanwhile) throws InterruptedException {
    final CountDownLatch appended = new CountDownLatch(1);
    final CountDownLatch othersCommitted = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread appender = new Thread(() -> {
      try {
        database.begin();
        try {
          vertex(from).newEdge("E", vertex(to));
        } finally {
          appended.countDown();
        }
        othersCommitted.await();
        database.commit();
      } catch (final Throwable e) {
        failure.set(e);
        if (database.isTransactionActive())
          database.rollback();
      }
    }, "appender");
    appender.start();
    appended.await();
    try {
      meanwhile.run();
    } finally {
      othersCommitted.countDown();
      appender.join();
    }
    return failure.get();
  }

  private <T> T compute(final Supplier<T> supplier) {
    final AtomicReference<T> result = new AtomicReference<>();
    database.transaction(() -> result.set(supplier.get()));
    return result.get();
  }

  private Vertex vertex(final RID rid) {
    return database.lookupByRID(rid, true).asVertex();
  }

  private List<RID> neighbours(final RID rid, final Vertex.DIRECTION direction) {
    final List<RID> result = new ArrayList<>();
    for (final Vertex v : vertex(rid).getVertices(direction, "E"))
      result.add(v.getIdentity());
    return result;
  }

  /*
   * Issue #11592: a transaction that created the first relationship to a vertex committed although a concurrent transaction deleted
   * that vertex, when a third one inserted a vertex that took the deleted one's RID before the commit. The edge-list head merge of
   * #11498 put the relationship on the new vertex, which did not exist when the relationship was created. The commit is refused
   * with a retryable conflict again, as it was before #11498 and as it still is with the slot merge off.
   */
  private static final long WAIT_S = 30;

  private void createSingleBucketGraph() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V", 1).createProperty("name", Type.STRING);
      database.getSchema().createEdgeType("E", 1);
    });
  }

  // Regression: #11592
  @Test
  void aRelationshipToAVertexReplacedConcurrentlyUnderItsRidConflicts() throws Exception {
    createSingleBucketGraph();
    assertRelationshipToReplacedVertexConflicts("new");
  }

  // Regression: #11592
  @Test
  void aRelationshipToAVertexReplacedConcurrentlyByAnIdenticalOneConflicts() throws Exception {
    createSingleBucketGraph();
    // the new vertex has the same bytes as the one the transaction read: no comparison of the two images can tell them apart
    assertRelationshipToReplacedVertexConflicts("b");
  }

  // Regression: #11592
  @Test
  void aVertexReplacedByAnIdenticalOneBeforeTheTransactionWritesItConflicts() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final AtomicReference<Vertex> readB = new AtomicReference<>();
    final AtomicReference<RID> replacement = new AtomicReference<>();

    // the transaction reads b alive and pins its page only after the identical vertex took the RID: the version it pins is the
    // latest one, and comparing the image it read with the pinned one cannot mark the read stale
    final Throwable failure = interleave(() -> readB.set(vertex(b)), () -> {
      database.transaction(() -> vertex(b).delete());
      replacement.set(newVertex("b"));
    }, () -> vertex(a).newEdge("E", readB.get()));

    assertThat(replacement.get()).as("the new vertex reuses the RID of the deleted one").isEqualTo(b);
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    database.transaction(() -> {
      assertThat(edgeCount()).isZero();
      assertThat(neighbours(b, Vertex.DIRECTION.IN)).isEmpty();
    });
  }

  // Regression: #11592
  @Test
  void appendsOverflowingAChunkFilledUnderTheRidOfAVertexReplacedConcurrentlyConflict() throws Exception {
    createSingleBucketGraph();
    // first chunks of the maximum size: a full one cannot grow, so appends that do not fit go in a new head chunk
    final int savedChunkSize = GlobalConfiguration.GRAPH_EDGE_LIST_INITIAL_CHUNK_SIZE.getValueAsInteger();
    GlobalConfiguration.GRAPH_EDGE_LIST_INITIAL_CHUNK_SIZE.setValue(LocalDatabase.MAX_RECOMMENDED_EDGE_LIST_CHUNK_SIZE);
    try {
      final RID a = newVertex("a");
      final RID sink = newVertex("sink");
      final List<RID> mine = new ArrayList<>();
      for (int i = 0; i < 11; i++)
        mine.add(newVertex("t" + i));
      final RID chunk = edgeAndOutHead(a, sink);
      final AtomicReference<RID> replacement = new AtomicReference<>();
      final AtomicReference<RID> replacementChunk = new AtomicReference<>();
      final long overflowsBefore = stats().edgeAppendMerges;

      // the transaction appends to a's chunk without filling it, so a is not written. Meanwhile a is deleted, an identical vertex
      // takes its RID, and its first chunk takes the RID of the one the transaction appended to and is filled up
      final Throwable failure = interleave(() -> {
        for (final RID t : mine)
          vertex(a).newEdge("E", vertex(t));
      }, () -> {
        database.transaction(() -> vertex(a).delete());
        replacement.set(newVertex("a"));
        replacementChunk.set(edgeAndOutHead(a, sink));
        database.transaction(() -> {
          while (replacementChunk.get().equals(((VertexInternal) vertex(a)).getOutEdgesHeadChunk()))
            vertex(a).newEdge("E", vertex(sink));
        });
      });

      assertThat(replacement.get()).as("the new vertex reuses the RID of the deleted one").isEqualTo(a);
      assertThat(replacementChunk.get()).as("the new vertex's chunk reuses the RID of the one appended to").isEqualTo(chunk);
      assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
      assertThat(stats().edgeAppendMerges).as("no append was moved to a new head chunk").isEqualTo(overflowsBefore);
      database.transaction(() -> assertThat(neighbours(a, Vertex.DIRECTION.OUT)).doesNotContainAnyElementsOf(mine));
    } finally {
      GlobalConfiguration.GRAPH_EDGE_LIST_INITIAL_CHUNK_SIZE.setValue(savedChunkSize);
    }
  }

  // Regression: #11592
  @Test
  void aVertexTheTransactionCreatedOnARidFreedSinceItBeganTakesItsRelationships() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final AtomicReference<RID> created = new AtomicReference<>();

    // the RID was freed by a commit after the transaction began, but the vertex holding it is the transaction's own
    final Throwable failure = interleave(() -> vertex(a), () -> database.transaction(() -> vertex(b).delete()), () -> {
      final MutableVertex vertex = database.newVertex("V").set("name", "new").save();
      created.set(vertex.getIdentity());
      vertex(a).newEdge("E", vertex);
    });

    assertThat(failure).isNull();
    assertThat(created.get()).isEqualTo(b);
    database.transaction(() -> assertThat(neighbours(b, Vertex.DIRECTION.IN)).containsExactly(a));
  }

  // Regression: #11592
  @Test
  void appendsReplayedInPlaceOnAChunkWithRoomUnderTheRidOfAVertexReplacedConcurrentlyConflict() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID sink = newVertex("sink");
    final RID target = newVertex("target");
    final RID chunk = edgeAndOutHead(a, sink);
    final AtomicReference<RID> replacement = new AtomicReference<>();
    final AtomicReference<RID> replacementChunk = new AtomicReference<>();

    // the transaction appends to a's chunk, which has room, so a is not written. Meanwhile a is deleted and an identical vertex
    // takes its RID, with a first chunk at the RID of the one appended to that still has room: the edge-append merge would
    // replay the appends on it
    final Throwable failure = interleave(() -> vertex(a).newEdge("E", vertex(target)), () -> {
      database.transaction(() -> vertex(a).delete());
      replacement.set(newVertex("a"));
      replacementChunk.set(edgeAndOutHead(a, sink));
    });

    assertThat(replacement.get()).as("the new vertex reuses the RID of the deleted one").isEqualTo(a);
    assertThat(replacementChunk.get()).as("the new vertex's chunk reuses the RID of the one appended to").isEqualTo(chunk);
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    database.transaction(() -> {
      assertThat(neighbours(a, Vertex.DIRECTION.OUT)).doesNotContain(target);
      assertThat(neighbours(target, Vertex.DIRECTION.IN)).isEmpty();
    });
  }

  // Regression: #11592
  @Test
  void aVertexReplacedBeforeTheTransactionBeganStillMergesItsEdgeListHead() throws Exception {
    createSingleBucketGraph();
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final RID c = newVertex("c");
    database.transaction(() -> vertex(b).delete());
    final RID replacement = newVertex("new");
    assertThat(replacement).isEqualTo(b);
    final long mergesBefore = stats().edgeListHeadMerges;

    // the transaction reads the vertex that holds the RID now, so its relationship is to that one and merges with a concurrent one
    final Throwable failure = interleave(() -> vertex(a).newEdge("E", vertex(replacement)),
        () -> database.transaction(() -> vertex(c).newEdge("E", vertex(replacement))));

    assertThat(failure).isNull();
    assertThat(stats().edgeListHeadMerges).isGreaterThan(mergesBefore);
    database.transaction(() -> assertThat(neighbours(replacement, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(a, c));
  }

  private void assertRelationshipToReplacedVertexConflicts(final String replacementName) throws Exception {
    final RID a = newVertex("a");
    final RID b = newVertex("b");
    final AtomicReference<RID> replacement = new AtomicReference<>();

    // b gets its first incoming relationship in the first transaction; meanwhile b is deleted and a new vertex takes its RID
    final Throwable failure = interleave(() -> vertex(a).newEdge("E", vertex(b)), () -> {
      database.transaction(() -> vertex(b).delete());
      replacement.set(newVertex(replacementName));
    });

    assertThat(replacement.get()).as("the new vertex reuses the RID of the deleted one").isEqualTo(b);
    // #12123: a real delete keeps its own wording, the replicated page write has another
    assertThat(failure).isInstanceOf(ConcurrentModificationException.class)
        .hasMessage("Record " + b + " was deleted by a concurrent transaction. Please retry the operation");
    database.transaction(() -> {
      assertThat(edgeCount()).isZero();
      assertThat(neighbours(a, Vertex.DIRECTION.OUT)).isEmpty();
      assertThat(neighbours(b, Vertex.DIRECTION.IN)).isEmpty();
      assertThat(vertex(b).getString("name")).isEqualTo(replacementName);
    });
  }

  /**
   * Runs {@code first} in a transaction on a thread of its own, then {@code second} on this thread, which commits its own
   * transactions, then commits the first one.
   *
   * @return what the first transaction failed with, or null when it committed
   */
  private Throwable interleave(final Runnable first, final Runnable second) throws Exception {
    return interleave(first, second, () -> {
    });
  }

  /**
   * Same as {@link #interleave(Runnable, Runnable)}, with {@code then} run in the first transaction after {@code second}, before
   * its commit.
   */
  private Throwable interleave(final Runnable first, final Runnable second, final Runnable then) throws Exception {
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
        then.run();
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

  /** The relationships in the type, counted by a query rather than read from the bucket record counter. */
  private long edgeCount() {
    try (final ResultSet result = database.query("sql", "SELECT count(@rid) AS c FROM E")) {
      return result.next().<Number>getProperty("c").longValue();
    }
  }

  private RID newVertex(final String name) {
    return compute(() -> database.newVertex("V").set("name", name).save().getIdentity());
  }

  /** Creates the relationship {@code from} to {@code to} in a transaction of its own, then answers {@code from}'s out head. */
  private RID edgeAndOutHead(final RID from, final RID to) {
    return compute(() -> {
      vertex(from).newEdge("E", vertex(to));
      return ((VertexInternal) vertex(from)).getOutEdgesHeadChunk();
    });
  }

  private PageManager.PPageManagerStats stats() {
    return ((DatabaseInternal) database).getPageManager().getStats();
  }

  /*
   * Issue #12644: "Edge list head chunk ... not visible yet (concurrent commit in flight)" was raised for a head chunk that is
   * visible, and no wait made it so. The transaction had written the edges page the new head chunk is on (it appended to another
   * chunk there), its copy of that page predates the commit that created the chunk, and every read of the page goes through that
   * copy, while the vertex itself is read from the committed page, so its head points at a chunk the transaction's page cannot
   * contain. Nothing in flight was left to wait for. The relationship is created, and the transaction commits.
   * <p>
   * One edge bucket per direction, so every chunk of a direction is on one page.
   */
  private void createIndexedSingleBucketGraph() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V", 1).createProperty("id", Type.INTEGER);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
      database.getSchema().createEdgeType("E", 1);
      for (int i = 0; i < 6; i++)
        database.newVertex("V").set("id", i).save();
      create(0, 5);
      create(1, 4);
    });
  }

  // Regression: #12644
  @Test
  void aFirstChunkCreatedMeanwhileOnAPageTheTransactionHoldsIsReachedWithTheCypherStatementsOfTheReport() throws Exception {
    createIndexedSingleBucketGraph();
    final Throwable failure = interleaveHeldPage(() -> cypher(0, 4), () -> cypherInATransactionOfItsOwn(2, 5), () -> cypher(2, 4));

    assertThat(failure).isNull();
    assertThat(neighboursHeldPage(0, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(neighboursHeldPage(1, Vertex.DIRECTION.OUT)).containsExactly(id(4));
    assertThat(neighboursHeldPage(2, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(neighboursHeldPage(4, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(id(1), id(0), id(2));
    assertThat(neighboursHeldPage(5, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(id(0), id(2));
  }

  // Regression: #12644
  @Test
  void aFirstChunkCreatedMeanwhileOnAPageTheTransactionHoldsIsReachedWithTheJavaApi() throws Exception {
    createIndexedSingleBucketGraph();
    final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> database.transaction(() -> javaApi(2, 5)), () -> javaApi(2, 4));

    assertThat(failure).isNull();
    assertThat(neighboursHeldPage(2, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(neighboursHeldPage(4, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(id(1), id(0), id(2));
    assertThat(edgeCount()).isEqualTo(5);
  }

  // Regression: #12644
  @Test
  void theIncomingListIsReachedToo() throws Exception {
    createIndexedSingleBucketGraph();
    // the transaction holds the page of the incoming lists through an append to vertexHeldPage 4's list, and a commit gives vertexHeldPage 3 its
    // first incoming chunk on it
    final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> database.transaction(() -> javaApi(5, 3)), () -> javaApi(1, 3));

    assertThat(failure).isNull();
    assertThat(neighboursHeldPage(3, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(id(5), id(1));
    assertThat(neighboursHeldPage(4, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(id(1), id(0));
    assertThat(edgeCount()).isEqualTo(5);
  }

  // Regression: #12644
  @Test
  void aTransactionThatRetriesFindsTheSameResultAsOneThatDoesNot() throws Exception {
    createIndexedSingleBucketGraph();
    // several relationships from the transaction to vertices whose first chunk a commit created meanwhile
    final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> {
      database.transaction(() -> javaApi(2, 5));
      database.transaction(() -> javaApi(3, 5));
    }, () -> {
      javaApi(2, 4);
      javaApi(3, 4);
    });

    assertThat(failure).isNull();
    assertThat(neighboursHeldPage(2, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(neighboursHeldPage(3, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(neighboursHeldPage(4, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(id(1), id(0), id(2), id(3));
    assertThat(edgeCount()).isEqualTo(7);
  }

  // Regression: #12644
  @Test
  void aListCreatedMeanwhileOnAPageTheTransactionHoldsIsReadByTheTransaction() throws Exception {
    createIndexedSingleBucketGraph();
    // no relationship is created by the transaction after the commit: the read alone went through the image of the page, and found
    // no record behind the head the vertexHeldPage points at
    final AtomicReference<List<RID>> readInTransaction = new AtomicReference<>();
    final AtomicReference<List<Integer>> readByCypher = new AtomicReference<>();

    final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> database.transaction(() -> javaApi(2, 5)), () -> {
      final List<RID> read = new ArrayList<>();
      for (final Vertex v : vertexHeldPage(2).getVertices(Vertex.DIRECTION.OUT, "E"))
        read.add(v.getIdentity());
      readInTransaction.set(read);

      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet result = database.query("opencypher", "MATCH (a:V {id: 2})-[:E]->(x) RETURN x.id AS id")) {
        while (result.hasNext())
          ids.add(result.next().<Number>getProperty("id").intValue());
      }
      readByCypher.set(ids);
    });

    assertThat(failure).isNull();
    assertThat(readInTransaction.get()).containsExactly(id(5));
    assertThat(readByCypher.get()).containsExactly(5);
  }

  // Regression: #12644
  @Test
  void theListIsReadInTheTransactionThatExtendedItBehindAChunkItsPageImageCannotHold() throws Exception {
    createIndexedSingleBucketGraph();
    final AtomicReference<List<RID>> readInTransaction = new AtomicReference<>();
    final AtomicReference<Long> countInTransaction = new AtomicReference<>();

    final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> database.transaction(() -> javaApi(2, 5)), () -> {
      javaApi(2, 4);
      // the chunk the commit created is behind the one this transaction put in front of it
      final List<RID> read = new ArrayList<>();
      for (final Vertex v : vertexHeldPage(2).getVertices(Vertex.DIRECTION.OUT, "E"))
        read.add(v.getIdentity());
      readInTransaction.set(read);
      countInTransaction.set(vertexHeldPage(2).countEdges(Vertex.DIRECTION.OUT, "E"));
    });

    assertThat(failure).isNull();
    assertThat(readInTransaction.get()).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(countInTransaction.get()).isEqualTo(2L);
  }

  // Regression: #12644
  @Test
  void aSuperNodeDirectoryCreatedMeanwhileOnAPageTheTransactionHoldsIsAppendedTo() throws Exception {
    createIndexedSingleBucketGraph();
    final int savedThreshold = GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.getValueAsInteger();
    final int savedStripes = GlobalConfiguration.GRAPH_SUPERNODE_STRIPES.getValueAsInteger();
    GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(64);
    GlobalConfiguration.GRAPH_SUPERNODE_STRIPES.setValue(4);
    try {
      // the commit promotes vertexHeldPage 2 to a super node: the head it leaves is a directory, on the page the transaction holds
      final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> database.transaction(() -> {
        for (int i = 0; i < 300; i++)
          javaApi(2, 5);
      }), () -> javaApi(2, 4));

      assertThat(failure).isNull();
      database.transaction(() -> {
        assertThat(database.lookupByRID(((VertexInternal) vertexHeldPage(2)).getOutEdgesHeadChunk(), true)).isInstanceOf(StripeDirectory.class);
        assertThat(vertexHeldPage(2).countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(301L);
        assertThat(vertexHeldPage(4).countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(3L);
      });
    } finally {
      GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD.setValue(savedThreshold);
      GlobalConfiguration.GRAPH_SUPERNODE_STRIPES.setValue(savedStripes);
    }
  }

  // Regression: #12644
  @Test
  void aTransactionUnderRepeatableReadStillExtendsTheList() throws Exception {
    createIndexedSingleBucketGraph();
    // a guard, not a reproduction: the read of a record the image cannot hold is READ_COMMITTED only, and a snapshot must keep
    // appending relationships the same way
    final Throwable failure = interleaveHeldPage(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ, () -> javaApi(0, 4),
        () -> database.transaction(() -> javaApi(2, 5)), () -> javaApi(2, 4));

    assertThat(failure).isNull();
    assertThat(neighboursHeldPage(2, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(id(5), id(4));
    assertThat(edgeCount()).isEqualTo(5);
  }

  // Regression: #12644
  @Test
  void aRecordCommittedMeanwhileOnAPageTheTransactionHoldsIsReadUnderReadCommittedOnly() throws Exception {
    createIndexedSingleBucketGraph();
    final AtomicReference<RID> created = new AtomicReference<>();
    final AtomicReference<Boolean> hiddenFromReadCommitted = new AtomicReference<>();
    final AtomicReference<Boolean> hiddenOfARecordInTheImage = new AtomicReference<>();
    final AtomicReference<String> readUnderReadCommitted = new AtomicReference<>();
    final AtomicReference<Boolean> existsUnderReadCommitted = new AtomicReference<>();

    // the transaction writes vertexHeldPage 0, so it holds the page of the vertices as it was then
    final Throwable failure = interleaveHeldPage(() -> vertexHeldPage(0).modify().set("name", "zero").save(),
        () -> created.set(compute(() -> database.newVertex("V").set("id", 6).set("name", "six").save().getIdentity())), () -> {
          final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(created.get().getBucketId());
          hiddenFromReadCommitted.set(bucket.isRecordHiddenByOwnPageImage(created.get()));
          hiddenOfARecordInTheImage.set(bucket.isRecordHiddenByOwnPageImage(id(0)));
          readUnderReadCommitted.set(database.lookupByRID(created.get(), true).asVertex().getString("name"));
          existsUnderReadCommitted.set(database.existsRecord(created.get()));
        });

    assertThat(failure).isNull();
    assertThat(hiddenFromReadCommitted.get()).isTrue();
    assertThat(hiddenOfARecordInTheImage.get()).isFalse();
    assertThat(readUnderReadCommitted.get()).isEqualTo("six");
    assertThat(existsUnderReadCommitted.get()).as("existsRecord agrees with the read").isTrue();

    // a snapshot is what REPEATABLE_READ asks for: the record committed after it was taken is not in it
    final AtomicReference<Throwable> underRepeatableRead = new AtomicReference<>();
    final AtomicReference<Boolean> existsUnderRepeatableRead = new AtomicReference<>();
    final Throwable repeatableReadFailure = interleaveHeldPage(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ,
        () -> vertexHeldPage(1).modify().set("name", "one").save(),
        () -> compute(() -> database.newVertex("V").set("id", 7).set("name", "seven").save().getIdentity()), () -> {
          final RID seven = new RID(created.get().getBucketId(), created.get().getPosition() + 1);
          existsUnderRepeatableRead.set(database.existsRecord(seven));
          try {
            database.lookupByRID(seven, true);
          } catch (final Throwable e) {
            underRepeatableRead.set(e);
          }
        });

    assertThat(repeatableReadFailure).isNull();
    assertThat(underRepeatableRead.get()).isInstanceOf(RecordNotFoundException.class);
    assertThat(existsUnderRepeatableRead.get()).isFalse();
  }

  // Regression: #12644
  @Test
  void aRemovalFromAChunkTheImageOfThePageCannotHoldIsRefusedAtTheStatementWithTheReason() throws Exception {
    createIndexedSingleBucketGraph();
    final AtomicReference<RID> edge = new AtomicReference<>();

    // the chunk can be read, and an entry removed from it would be written through the image of the page that has no slot for it
    final Throwable failure = interleaveHeldPage(() -> javaApi(0, 4), () -> edge.set(compute(() -> vertexHeldPage(2).newEdge("E", vertexHeldPage(5)).getIdentity())),
        () -> database.lookupByRID(edge.get(), true).asEdge().delete());

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class).hasMessageContaining("predates the commit that created it");
    // the refused transaction left nothing behind
    assertThat(neighboursHeldPage(2, Vertex.DIRECTION.OUT)).containsExactly(id(5));
    assertThat(edgeCount()).isEqualTo(3);
  }

  // Regression: #12644
  @Test
  void aContinuationChunkCommittedMeanwhileIsNotARecordHiddenByTheImage() throws Exception {
    createIndexedSingleBucketGraph();
    final AtomicReference<RID> created = new AtomicReference<>();
    final List<RID> hidden = new ArrayList<>();

    // the continuation chunks of a record that outgrew its page are slots of the same bucket, and no record of their own. The
    // commit of the first transaction is not the subject here, the commit that rewrote its page may well refuse it
    interleaveHeldPage(() -> vertexHeldPage(0).modify().set("name", "zero").save(),
        () -> created.set(compute(() -> database.newVertex("V").set("id", 6).set("blob", "x".repeat(200_000)).save().getIdentity())),
        () -> {
          final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(created.get().getBucketId());
          for (int page = 0; page < bucket.getTotalPages(); page++)
            for (int slot = 0; slot < bucket.getMaxRecordsInPage(); slot++) {
              final RID rid = new RID(created.get().getBucketId(), (long) page * bucket.getMaxRecordsInPage() + slot);
              if (bucket.isRecordHiddenByOwnPageImage(rid))
                hidden.add(rid);
            }
        });

    // the record is on a page the transaction does not hold, and the chunk that is on its page is not a record
    assertThat(hidden).isEmpty();
    assertThat(database.lookupByRID(created.get(), true).asVertex().getString("blob")).hasSize(200_000);
  }

  // Regression: #12644
  @Test
  void aRecordTheTransactionDeletedItselfIsNotBroughtBackFromTheCommittedPage() {
    createIndexedSingleBucketGraph();
    database.transaction(() -> {
      final RID doomed = id(3);
      vertexHeldPage(0).modify().set("name", "zero").save();
      vertexHeldPage(3).delete();

      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(doomed.getBucketId());
      // the committed page still holds it: it is gone for the transaction, not hidden from it
      assertThat(bucket.existsRecordInCommittedPage(doomed)).isTrue();
      assertThat(bucket.isRecordHiddenByOwnPageImage(doomed)).isFalse();
      assertThatThrownBy(() -> database.lookupByRID(doomed, true)).isInstanceOf(RecordNotFoundException.class);
    });
  }

  // Regression: #12644
  @Test
  void aSlotNobodyHasCommittedIsNotHidden() {
    createIndexedSingleBucketGraph();
    // the committed page has nothing there either: a head like that is a publication in flight, which stays a retryable conflict
    database.transaction(() -> {
      final RID head = ((VertexInternal) vertexHeldPage(0)).getOutEdgesHeadChunk();
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(head.getBucketId());
      final RID absent = new RID(head.getBucketId(), head.getPosition() + 50);

      assertThat(bucket.isRecordHiddenByOwnPageImage(absent)).isFalse();
    });
  }

  private void create(final int from, final int to) {
    javaApi(from, to);
  }

  private void javaApi(final int from, final int to) {
    vertexHeldPage(from).newEdge("E", vertexHeldPage(to));
  }

  private Vertex vertexHeldPage(final int id) {
    try (final ResultSet result = database.query("sql", "SELECT FROM V WHERE id = ?", id)) {
      return result.next().getVertex().get();
    }
  }

  private RID id(final int id) {
    return vertexHeldPage(id).getIdentity();
  }

  private void cypher(final int from, final int to) {
    database.command("opencypher", "MATCH (a:V {id: " + from + "}), (x:V {id: " + to + "}) CREATE (a)-[:E]->(x)").close();
  }

  private void cypherInATransactionOfItsOwn(final int from, final int to) {
    database.transaction(() -> cypher(from, to));
  }

  private List<RID> neighboursHeldPage(final int id, final Vertex.DIRECTION direction) {
    final List<RID> result = new ArrayList<>();
    database.transaction(() -> {
      for (final Vertex v : vertexHeldPage(id).getVertices(direction, "E"))
        result.add(v.getIdentity());
    });
    return result;
  }

  /**
   * Runs {@code first} in a transaction that stays open, then {@code second} (which commits by itself) from the calling thread,
   * then {@code then} in the first transaction, and commits it.
   *
   * @return what the first transaction failed with, or null when it committed
   */
  private Throwable interleaveHeldPage(final Runnable first, final Runnable second, final Runnable then) throws Exception {
    return interleaveHeldPage(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED, first, second, then);
  }

  private Throwable interleaveHeldPage(final Database.TRANSACTION_ISOLATION_LEVEL isolation, final Runnable first, final Runnable second,
      final Runnable then) throws Exception {
    final CountDownLatch firstStarted = new CountDownLatch(1);
    final CountDownLatch secondCommitted = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    final Thread thread = new Thread(() -> {
      try {
        database.begin(isolation);
        try {
          first.run();
        } finally {
          firstStarted.countDown();
        }
        if (!secondCommitted.await(WAIT_S, TimeUnit.SECONDS))
          throw new IllegalStateException("the second step did not finish within " + WAIT_S + "s");
        then.run();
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

  /*
   * Issue #12644: writers that create relationships between shared vertices on one edge bucket per direction, so every chunk is on
   * one page and a transaction that appended to a chunk holds a copy of the page that the commits of the others outdate. Every
   * relationship a transaction committed is reachable from both its ends, and none is lost, whichever of the transactions retried.
   */
  private static final int  VERTICES       = 300;

  private static final int  WRITERS        = 8;

  private static final int  TX_PER_WRITER  = 30;

  private static final int  EDGES_PER_TX   = 10;

  private static final int  ATTEMPTS       = 50;

  private static final long TIMEOUT_SECOND = 120;

  private final RID[] vertices = new RID[VERTICES];

  private void createSharedVertices() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V", 1);
      database.getSchema().createEdgeType("E", 1);
      for (int i = 0; i < VERTICES; i++)
        vertices[i] = database.newVertex("V").save().getIdentity();
    });
  }

  // Regression: #12644
  @Test
  void everyCommittedRelationshipIsReachableFromBothEnds() throws Exception {
    createSharedVertices();
    final AtomicLong committedEdges = new AtomicLong();
    final AtomicLong gaveUp = new AtomicLong();

    final ExecutorService executor = Executors.newFixedThreadPool(WRITERS);
    try {
      final List<Future<?>> futures = new ArrayList<>();
      for (int w = 0; w < WRITERS; w++) {
        final long seed = 12644L + w;
        futures.add(executor.submit(() -> {
          final Random random = new Random(seed);
          for (int t = 0; t < TX_PER_WRITER; t++) {
            final int[] from = new int[EDGES_PER_TX];
            final int[] to = new int[EDGES_PER_TX];
            for (int e = 0; e < EDGES_PER_TX; e++) {
              from[e] = random.nextInt(VERTICES);
              to[e] = random.nextInt(VERTICES);
            }
            boolean committed = false;
            for (int attempt = 0; attempt < ATTEMPTS && !committed; attempt++) {
              database.begin();
              try {
                for (int e = 0; e < EDGES_PER_TX; e++)
                  database.lookupByRID(vertices[from[e]], true).asVertex().newEdge("E", database.lookupByRID(vertices[to[e]], true).asVertex());
                database.commit();
                committed = true;
              } catch (final ConcurrentModificationException e) {
                if (database.isTransactionActive())
                  database.rollback();
              }
            }
            if (committed)
              committedEdges.addAndGet(EDGES_PER_TX);
            else
              gaveUp.incrementAndGet();
          }
          return null;
        }));
      }
      for (final Future<?> future : futures)
        future.get(TIMEOUT_SECOND, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }

    assertThat(gaveUp.get()).as("transactions that ran out of attempts").isZero();
    assertThat(committedEdges.get()).isEqualTo((long) WRITERS * TX_PER_WRITER * EDGES_PER_TX);

    database.transaction(() -> {
      assertThat(edgeCount()).isEqualTo(committedEdges.get());

      long outgoing = 0;
      long incoming = 0;
      for (final RID rid : vertices) {
        final Vertex vertex = database.lookupByRID(rid, true).asVertex();
        outgoing += vertex.countEdges(Vertex.DIRECTION.OUT, "E");
        incoming += vertex.countEdges(Vertex.DIRECTION.IN, "E");
      }
      assertThat(outgoing).as("relationships reached from their source").isEqualTo(committedEdges.get());
      assertThat(incoming).as("relationships reached from their target").isEqualTo(committedEdges.get());
    });
  }
}
