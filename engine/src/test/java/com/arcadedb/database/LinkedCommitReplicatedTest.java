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
package com.arcadedb.database;

import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The commit over linked databases on the leader of a cluster (issue #15819), with a replication that fails where a test asks it to. The
 * same commit on a real cluster is in {@code HaDatabaseLinksIT}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LinkedCommitReplicatedTest {
  private static final String ROOT = "target/databases/LinkedCommitReplicatedTest";

  private final List<String> steps = new ArrayList<>();
  private       Node         orders;
  private       Node         products;
  private       RID          order;
  private       RID          bike;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    final Database ordersDb = new DatabaseFactory(ROOT + "/orders").create();
    final Database productsDb = new DatabaseFactory(ROOT + "/products").create();
    productsDb.getSchema().createVertexType("Product");
    ordersDb.getSchema().createVertexType("Order");
    ordersDb.getSchema().createEdgeType("Contains");
    DatabaseLinks.create(ordersDb, "products");
    productsDb.transaction(() -> bike = productsDb.newVertex("Product").save().getIdentity());
    ordersDb.transaction(() -> order = ordersDb.newVertex("Order").save().getIdentity());
    orders = new Node((LocalDatabase) ordersDb);
    products = new Node((LocalDatabase) productsDb);
  }

  @AfterEach
  void tearDown() {
    for (final Node node : new Node[] { orders, products }) {
      node.local.setWrappedDatabaseInstance(node.local);
      while (node.local.isTransactionActive())
        node.local.rollback();
      node.local.drop();
    }
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @Test
  void bothDatabasesArePreparedBeforeTheSourceIsPublished() {
    connect();
    assertEdges(1, 1);
    assertThat(steps).containsExactly("enter orders", "enter products", "prepare orders", "prepare products", "publish orders",
        "publish products", "leave products", "leave orders");
    assertReleased();
    assertThat(LinkedCommit.settleInterrupted(orders.served, 60_000L)).as("the note is not old enough").isTrue();
    assertThat(notes()).isEqualTo(1);
  }

  @Test
  void aNodeThatCannotCommitRefusesBeforeAnythingIsWritten() {
    orders.refusal = "not the leader";
    assertThatThrownBy(this::connect).hasStackTraceContaining("not the leader");
    assertNothingWritten();

    // THE OTHER DATABASE IS ASKED AT THE COMMIT
    orders.refusal = null;
    products.refusal = "being replaced";
    assertThatThrownBy(this::connect).hasStackTraceContaining("being replaced");
    assertThat(steps).isEmpty();
    assertNothingWritten();
  }

  @Test
  void aLinkedDatabaseThatIsNotReplicatedIsRefused() {
    products.local.setWrappedDatabaseInstance(products.local);
    assertThatThrownBy(this::connect).isInstanceOf(DatabaseLinkException.class).hasStackTraceContaining("'products' is not replicated");
    products.local.setWrappedDatabaseInstance(products.served);
    assertNothingWritten();
  }

  @Test
  void aConflictInTheFirstPhaseOfTheSecondDatabaseGivesUpTheFirstOne() {
    products.failPrepare = true;
    assertThatThrownBy(this::connect).isInstanceOf(ConcurrentModificationException.class);
    assertThat(steps).containsExactly("enter orders", "enter products", "prepare orders", "abandon orders", "leave products", "leave orders");
    assertNothingWritten();
  }

  @Test
  void aCommitTheClusterRefusesIsRolledBackInBoth() {
    orders.failPublish = true;
    assertThatThrownBy(this::connect).isInstanceOf(TransactionException.class).hasMessage("no quorum");
    assertThat(steps).contains("abandon products").doesNotContain("publish products");
    assertNothingWritten();
  }

  /** The cluster has the transaction, this node could not apply it: the other databases are written, and then the caller is told. */
  @Test
  void anErrorAfterTheClusterCommittedDoesNotStopTheOtherDatabase() {
    orders.reported = new TransactionException("applied by the others");
    assertThatThrownBy(this::connect).isInstanceOf(TransactionException.class).hasMessage("applied by the others");
    assertEdges(1, 1);
    assertReleased();

    orders.reported = null;
    products.reported = new TransactionException("applied by the others");
    connect();
    assertEdges(2, 2);
    assertReleased();
  }

  /** A load that goes on, or is closed, after the error does not write the same edges again. */
  @Test
  void aLoadDoesNotRepeatWhatTheClusterCommittedWithAnError() {
    orders.reported = new TransactionCommittedRemotelyException("not confirmed by every peer");
    try (final GraphBatch batch = orders.local.batch().withBatchSize(2).build()) {
      batch.newEdge(order, "Contains", linkedBike());
      assertThatThrownBy(() -> batch.newEdge(order, "Contains", linkedBike())).isSameAs(orders.reported);
      assertThat(batch.getTotalEdgesCreated()).isEqualTo(2);
      orders.reported = null;
    }
    assertEdges(2, 2);
    assertReleased();
  }

  /** The other database missed its part: the edges are counted, and completed by the leader instead of being written again. */
  @Test
  void aLoadDoesNotRepeatACommitTheOtherDatabaseMissed() {
    products.failPublish = true;
    try (final GraphBatch batch = orders.local.batch().withBatchSize(2).build()) {
      batch.newEdge(order, "Contains", linkedBike());
      assertThatThrownBy(() -> batch.newEdge(order, "Contains", linkedBike())).isInstanceOf(LinkedCommitIncompleteException.class);
      assertThat(batch.getTotalEdgesCreated()).isEqualTo(2);
      products.failPublish = false;
    }
    assertEdges(2, 0);
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isTrue();
    assertEdges(2, 2);
  }

  /** The cluster can have committed it or not: the edges are not counted, and not written again. */
  @Test
  void aLoadDoesNotRepeatACommitOfUnknownOutcome() {
    orders.failPublishWith = new TransactionOutcomeUnknownException("no answer");
    try (final GraphBatch batch = orders.local.batch().withBatchSize(2).build()) {
      batch.newEdge(order, "Contains", linkedBike());
      assertThatThrownBy(() -> batch.newEdge(order, "Contains", linkedBike())).isSameAs(orders.failPublishWith);
      assertThat(batch.getTotalEdgesCreated()).isZero();
      orders.failPublishWith = null;
    }
    assertNothingWritten();
  }

  /** A record a listener hides is there: the commit that was interrupted is completed when it can be read, and the others at once. */
  @Test
  void aHiddenRecordIsNotTakenForADeletedOne() {
    products.failPublish = true;
    connectIncomplete();
    products.failPublish = false;
    final BeforeRecordReadListener hiding = rid -> false;
    products.local.getSchema().getType("Product").getEvents().registerListener(hiding);
    try {
      assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isFalse();
    } finally {
      products.local.getSchema().getType("Product").getEvents().unregisterListener(hiding);
    }
    assertEdges(1, 0);
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isTrue();
    assertEdges(1, 1);
  }

  private RID linkedBike() {
    return DatabaseLinks.newRID(orders.local, "products", bike);
  }

  @Test
  void theLeaderCompletesWhatTheOtherDatabaseMissed() {
    products.failPublish = true;
    connectIncomplete();
    assertEdges(1, 0);
    assertReleased();
    assertThat(notes()).isEqualTo(1);

    // NOT WHILE THE NOTE CAN BE THE ONE OF A COMMIT UNDER WAY, NOR BY A NODE THAT DOES NOT LEAD
    products.failPublish = false;
    assertThat(LinkedCommit.settleInterrupted(orders.served, 60_000L)).isTrue();
    assertEdges(1, 0);
    orders.term = -1;
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isFalse();
    assertEdges(1, 0);
    orders.term = 2;
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isTrue();
    assertEdges(1, 1);
    assertThat(notes()).isZero();
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).as("nothing left").isTrue();
  }

  @Test
  void aFailureWhileCompletingIsTriedAgainLater() {
    products.failPublish = true;
    connectIncomplete();
    products.failLocalCommits = Integer.MAX_VALUE;
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isFalse();
    products.failLocalCommits = 0;
    assertEdges(1, 0);
    assertThat(notes()).isEqualTo(1);
    assertThat(products.local.isTransactionActive()).isFalse();

    // A CONFLICT OR TWO ARE TRIED AGAIN AT ONCE
    products.failLocalCommits = 2;
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isTrue();
    assertEdges(1, 1);
    assertThat(notes()).isZero();
  }

  @Test
  void theEdgeOfAMissedDeleteIsCompletedFromTheDatabaseOfTheVertex() {
    connect();
    orders.failPublish = true;
    products.served.begin();
    products.served.lookupByRID(bike, true).asVertex().delete();
    assertThatThrownBy(products.served::commit).isInstanceOf(LinkedCommitIncompleteException.class).hasMessageContaining("orders");
    orders.failPublish = false;
    assertThat(products.local.countType("Product", false)).isZero();
    assertThat(orders.local.countType("Contains", false)).isEqualTo(1);
    assertThat(LinkedCommit.settleInterrupted(products.served, 0L)).isTrue();
    assertThat(orders.local.countType("Contains", false)).isZero();
  }

  /** The notes a former leader wrote are not deleted by the commits of the next term: their RIDs can be the ones of other notes by then. */
  @Test
  void theNotesOfAnotherTermAreLeftToTheRecovery() {
    connect();
    connect();
    assertThat(notes()).as("a commit deletes the notes of the ones before").isEqualTo(1);
    orders.term = 5;
    connect();
    assertThat(notes()).isEqualTo(2);
    assertThat(LinkedCommit.settleInterrupted(orders.served, 0L)).isTrue();
    assertThat(notes()).isZero();
    assertEdges(3, 3);
  }

  @Test
  void anEdgeIsRepairedOnlyByTheLeader() {
    products.failPublish = true;
    connectIncomplete();
    products.failPublish = false;
    final RID edge = orders.local.iterateType("Contains", false).next().getIdentity();
    final LinkedCommit.CrossEdge broken = new LinkedCommit.CrossEdge(orders.served, products.served, new RID(edge.getBucketId(), edge.getPosition()),
        new RID(bike.getBucketId(), bike.getPosition()), true);
    assertThat(LinkedCommit.brokenSideOf(broken)).isEqualTo(LinkedCommit.BrokenSide.POINTER);
    orders.term = -1;
    assertThat(LinkedCommit.repair(broken, written -> {
    })).isFalse();
    orders.term = 1;
    assertThat(LinkedCommit.repair(broken, written -> {
    })).isTrue();
    assertThat(LinkedCommit.brokenSideOf(broken)).isNull();
    assertEdges(1, 1);
  }

  // ------------------------------------------------------------------------------------------------------------------------------

  private void connect() {
    steps.clear();
    orders.served.begin();
    try {
      ((Vertex) orders.served.lookupByRID(order, true)).newEdge("Contains", DatabaseLinks.newRID(orders.served, "products", bike));
      orders.served.commit();
    } finally {
      if (orders.served.isTransactionActive())
        orders.served.rollback();
    }
  }

  /** The first database has the edge, the other one refused its part: the caller is told that it is committed, not to write it again. */
  private void connectIncomplete() {
    assertThatThrownBy(this::connect).isInstanceOf(LinkedCommitIncompleteException.class).hasMessageContaining("products").hasNoCause()
        .satisfies(e -> assertThat(e.getSuppressed()).hasSize(1));
  }

  private void assertNothingWritten() {
    assertEdges(0, 0);
    assertThat(notes()).isZero();
    assertReleased();
  }

  private void assertEdges(final int stored, final int pointers) {
    assertThat(orders.local.countType("Contains", false)).isEqualTo(stored);
    products.local.transaction(() -> {
      final var list = products.local.getGraphEngine()
          .getEdgeHeadChunk((VertexInternal) products.local.lookupByRID(bike, true), Vertex.DIRECTION.IN);
      final List<Object> entries = new ArrayList<>();
      if (list != null)
        list.entryIterator().forEachRemaining(entries::add);
      assertThat(entries).hasSize(pointers);
    });
  }

  private long notes() {
    return orders.local.countType(LinkedCommit.PENDING_TYPE, false);
  }

  /** No transaction is open, every gate was left, and another thread can write what the commit wrote. */
  private void assertReleased() {
    for (final Node node : new Node[] { orders, products }) {
      assertThat(node.local.isTransactionActive()).as(node.local.getName()).isFalse();
      assertThat(node.entered).as(node.local.getName()).isZero();
    }
    final List<Throwable> failures = new ArrayList<>();
    final Thread other = new Thread(() -> {
      try {
        orders.local.transaction(() -> orders.local.lookupByRID(order, true).asVertex().modify().set("seen", System.nanoTime()).save(), false, 1);
        products.local.transaction(() -> products.local.lookupByRID(bike, true).asVertex().modify().set("seen", System.nanoTime()).save(), false, 1);
      } catch (final Throwable e) {
        failures.add(e);
      }
    });
    other.start();
    try {
      other.join();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
    assertThat(failures).as("the locks were released").isEmpty();
  }

  /** A database served through a replication, as the wrapper of a cluster does: everything else is the one of the local database. */
  private final class Node implements LinkedCommit.Replication, InvocationHandler {
    private final LocalDatabase    local;
    private final DatabaseInternal served;
    private       long             term = 1;
    private       int              entered;
    private       String           refusal;
    private       boolean          failPrepare;
    private       boolean          failPublish;
    private       int              failLocalCommits;
    private       RuntimeException failPublishWith;
    private       RuntimeException reported;

    private Node(final LocalDatabase local) {
      this.local = local;
      this.served = (DatabaseInternal) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] { DatabaseInternal.class }, this);
      local.setWrappedDatabaseInstance(served);
    }

    @Override
    public Object invoke(final Object proxy, final Method method, final Object[] args) throws Throwable {
      switch (method.getName()) {
      case "isReplicated":
        return true;
      case "getLinkedCommitReplication":
        return this;
      case "getLeadershipTerm":
        return term;
      case "equals":
        return proxy == args[0] || local.equals(args[0]);
      case "commit":
        final TransactionContext tx = local.getTransaction();
        if (LinkedCommit.isNeededBy(tx)) {
          LinkedCommit.commitReplicated(served, tx);
          return null;
        }
        if (failLocalCommits > 0) {
          --failLocalCommits;
          throw new ConcurrentModificationException("conflict");
        }
        break;
      default:
        break;
      }
      try {
        return method.invoke(local, args);
      } catch (final InvocationTargetException e) {
        throw e.getCause();
      }
    }

    @Override
    public void checkCanCommit() {
      if (refusal != null)
        throw new TransactionException(refusal);
    }

    @Override
    public void enter() {
      ++entered;
      steps.add("enter " + local.getName());
    }

    @Override
    public void leave() {
      --entered;
      steps.add("leave " + local.getName());
    }

    @Override
    public Object prepare() {
      final TransactionContext tx = local.getTransaction();
      if (failPrepare) {
        tx.rollback();
        throw new ConcurrentModificationException("conflict");
      }
      steps.add("prepare " + local.getName());
      return new Prepared(tx, tx.commit1stPhase(true));
    }

    @Override
    public RuntimeException publish(final Object prepared) {
      final Prepared mine = (Prepared) prepared;
      steps.add("publish " + local.getName());
      if (failPublishWith != null) {
        mine.tx.rollback();
        throw failPublishWith;
      }
      if (failPublish) {
        mine.tx.rollback();
        throw new TransactionException("no quorum");
      }
      mine.tx.commit2ndPhase(mine.phase1);
      return reported;
    }

    @Override
    public void abandon(final Object prepared) {
      steps.add("abandon " + local.getName());
      ((Prepared) prepared).tx.rollback();
    }
  }

  private record Prepared(TransactionContext tx, TransactionContext.TransactionPhase1 phase1) {
  }
}
