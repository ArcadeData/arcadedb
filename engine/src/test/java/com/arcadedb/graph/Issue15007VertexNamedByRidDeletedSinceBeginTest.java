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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15007: a write that names a vertex by a RID it read (a Cypher label write re-creating the relationships of the vertex it
 * moves names the vertex at the other end of each by the RID in the edge list) asks the commit to refuse it when that vertex was
 * deleted after the transaction began: its RID can hold another vertex by then. The commit, and not the statement, decides, since
 * the delete can commit after the read.
 */
class Issue15007VertexNamedByRidDeletedSinceBeginTest extends TestHelper {
  private static final long WAIT_S = 30;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("V", 1).createProperty("name", Type.STRING);
      // what the transaction writes goes elsewhere, so its insert does not hold the slot the deleted vertex frees
      database.getSchema().createDocumentType("W", 1);
    });
  }

  @Test
  void aVertexDeletedAfterTheTransactionBeganRefusesTheCommit() throws Exception {
    final RID neighbour = newVertex("neighbour");

    final Throwable failure = interleave(() -> require(neighbour),
        () -> database.transaction(() -> database.lookupByRID(neighbour, false).delete()));

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertThat(count()).as("the transaction wrote nothing").isZero();
  }

  @Test
  void aVertexDeletedAndItsRidTakenByAnotherAfterTheTransactionBeganRefusesTheCommit() throws Exception {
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

  @Test
  void aVertexLeftAloneCommits() throws Exception {
    final RID neighbour = newVertex("neighbour");
    final RID other = newVertex("other");

    final Throwable failure = interleave(() -> require(neighbour),
        () -> database.transaction(() -> database.lookupByRID(other, false).delete()));

    assertThat(failure).isNull();
    assertThat(count()).isEqualTo(1L);
  }

  @Test
  void aVertexDeletedBeforeTheTransactionBeganCommits() throws Exception {
    final RID neighbour = newVertex("neighbour");
    database.transaction(() -> database.lookupByRID(neighbour, false).delete());

    final Throwable failure = interleave(() -> require(neighbour), () -> {
    });

    assertThat(failure).isNull();
    assertThat(count()).isEqualTo(1L);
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
}
