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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16313: the pages of a commit become visible one at a time, so a transaction that removes an edge can read the edge in the
 * list of one endpoint while the page of the other endpoint, or of its list, is not visible yet. The removal took that for an
 * endpoint that is gone, or for an entry that is missing, and left the entry of the other side behind: a link to a deleted edge, or an
 * extra relationship once the RID was given to a new edge. It has to fail with a retryable conflict instead.
 * <p>
 * Each test holds a commit half published ({@link PageManager#publishPagesHookForTesting}) and removes the edge meanwhile. Which pages
 * are visible at that point depends on the ids of the files, so a test goes through types of its own until the commit is held in the
 * state the test is about, and fails if it never is.
 */
class EdgeRemovalDuringPublicationTest extends TestHelper {
  private static final int  ROUNDS = 60;
  private static final long WAIT_S = 30;
  // the id property of the vertex the held commit creates, and of the vertices the others are connected to beforehand
  private static final int  NEW_ID   = 1_000;
  private static final int  OTHER_ID = -2;

  private final ExecutorService executor = Executors.newSingleThreadExecutor();

  @Override
  protected void endTest() {
    PageManager.publishPagesHookForTesting = null;
    executor.shutdownNow();
  }

  /** What the removing transaction does with the vertex {@code hub}, which the half published commit has connected to another one. */
  private interface Removal {
    void run(Vertex hub, Edge edge);
  }

  /** Which relationships are left once the retry has gone through. */
  private enum Outcome {
    EVERY_EDGE, ALL_BUT_THE_EDGE, NONE_OF_THE_HUB
  }

  @Test
  void deletingAVertexWhoseNewNeighbourIsNotVisibleYet() throws Exception {
    newNeighbour(Outcome.NONE_OF_THE_HUB, (hub, edge) -> hub.delete());
  }

  @Test
  void deletingAnEdgeWhoseNewEndpointIsNotVisibleYet() throws Exception {
    newNeighbour(Outcome.ALL_BUT_THE_EDGE, (hub, edge) -> edge.delete());
  }

  @Test
  void movingAVertexWhoseNewNeighbourIsNotVisibleYet() throws Exception {
    // MOVE VERTEX creates the new vertex after it read the edges of the old one: the held commit is released there
    newNeighbour(Outcome.EVERY_EDGE,
        (hub, edge) -> database.command("sql", "MOVE VERTEX " + hub.getIdentity() + " TO TYPE:Moved").close());
    assertThat(count("MATCH (n:Moved) WHERE n.id >= 0 RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void writingTheLabelOfAVertexWhoseNewNeighbourIsNotVisibleYet() throws Exception {
    newNeighbour(Outcome.EVERY_EDGE, (hub, edge) -> database.command("opencypher", "MATCH (n:Hub {id: $id}) SET n:Extra",
        Map.of("id", hub.getInteger("id"))).close());
    assertThat(count("MATCH (n:Hub:Extra) WHERE n.id >= 0 RETURN count(n) AS c")).isEqualTo(1);
  }

  @Test
  void deletingAVertexWhoseEntryInTheListOfAnExistingNeighbourIsNotVisibleYet() throws Exception {
    existingNeighbour(Outcome.NONE_OF_THE_HUB, (hub, edge) -> hub.delete());
  }

  @Test
  void deletingAnEdgeWhoseEntryInTheListOfAnExistingEndpointIsNotVisibleYet() throws Exception {
    existingNeighbour(Outcome.ALL_BUT_THE_EDGE, (hub, edge) -> edge.delete());
  }

  @Test
  void deletingALightweightEdgeWhoseEntryInTheListOfAnExistingEndpointIsNotVisibleYet() throws Exception {
    run(true, false, Outcome.ALL_BUT_THE_EDGE, (hub, edge) -> edge.delete());
  }

  /** An edge whose endpoint has been gone for long is removed as before: nothing is published meanwhile, there is nothing to wait for. */
  @Test
  void anEdgeWithADanglingEndpointIsStillRemoved() {
    schema();
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final Vertex hub = database.newVertex("Hub").set("id", 0).save();
      final Vertex far = database.newVertex("Hub").set("id", 1).save();
      rids[0] = far.getIdentity();
      rids[1] = hub.newEdge("R", far).getIdentity();
    });
    // The record alone: the edge and its entries stay
    database.transaction(() -> {
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rids[0].getBucketId());
      bucket.deleteRecord(rids[0]);
      ((DatabaseInternal) database).getTransaction().updateBucketRecordDelta(bucket.getFileId(), -1);
    });
    database.transaction(() -> rids[1].asEdge().delete());

    database.transaction(() -> {
      assertThat(database.existsRecord(rids[1])).isFalse();
      final Vertex hub = database.query("sql", "SELECT FROM Hub WHERE id = 0").nextIfAvailable().getVertex().orElseThrow();
      assertThat(hub.countEdges(Vertex.DIRECTION.OUT, "R")).isZero();
    });
  }

  private void newNeighbour(final Outcome outcome, final Removal removal) throws Exception {
    run(false, true, outcome, removal);
  }

  private void existingNeighbour(final Outcome outcome, final Removal removal) throws Exception {
    run(false, false, outcome, removal);
  }

  private void schema() {
    database.getSchema().createVertexType("V", 1);
    database.getSchema().createVertexType("Hub", 1).addSuperType("V");
    database.getSchema().createVertexType("Moved", 1).addSuperType("V");
    database.getSchema().createEdgeType("R", 1);
  }

  private void run(final boolean lightweight, final boolean newNeighbour, final Outcome outcome, final Removal removal) throws Exception {
    schema();
    // The composite type of a label write exists already: creating it needs a lock the held commit has
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Hub {id: -1}), (:Moved {id: -1})").close();
      database.command("opencypher", "MATCH (n:Hub {id: -1}) SET n:Extra").close();
    });

    final AtomicReference<CountDownLatch> release = new AtomicReference<>();
    final AtomicReference<Future<?>> held = new AtomicReference<>();
    final Thread remover = Thread.currentThread();
    final BeforeRecordCreateListener releaseBeforeTheCopy = record -> {
      if (Thread.currentThread() == remover && record instanceof Vertex && release.get() != null)
        release(release.get(), held.get());
      return true;
    };
    database.getEvents().registerListener(releaseBeforeTheCopy);
    boolean reached = false;
    try {
      for (int round = 0; round < ROUNDS && !reached; round++)
        reached = round(round, lightweight, newNeighbour, outcome, removal, release, held);
    } finally {
      database.getEvents().unregisterListener(releaseBeforeTheCopy);
    }
    assertThat(reached).as("a commit was held with the edge visible from one side only").isTrue();
  }

  /** @return whether the commit was held in the state the test is about */
  private boolean round(final int round, final boolean lightweight, final boolean newNeighbour, final Outcome outcome,
      final Removal removal, final AtomicReference<CountDownLatch> release, final AtomicReference<Future<?>> held) throws Exception {
    // Types of its own, so files of its own, with a record on every page the commit writes: a new page is published before the others
    final String farType = "Far" + round;
    database.getSchema().createVertexType(farType, 1).addSuperType("V");
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      final Vertex hub = database.newVertex("Hub").set("id", round).save();
      final Vertex far = database.newVertex(farType).set("id", round).save();
      // Both have a list in both directions, and no edge with each other: removing one would conflict with the held commit by itself
      final Vertex other = database.newVertex("Hub").set("id", OTHER_ID).save();
      for (final Vertex vertex : new Vertex[] { hub, far }) {
        vertex.newEdge("R", other);
        other.newEdge("R", vertex);
      }
      rids[0] = hub.getIdentity();
      rids[1] = far.getIdentity();
    });

    final CountDownLatch paused = new CountDownLatch(1);
    final CountDownLatch resume = new CountDownLatch(1);
    final AtomicReference<Thread> writer = new AtomicReference<>();
    final AtomicReference<RID> neighbour = new AtomicReference<>();
    final AtomicReference<RID> edge = new AtomicReference<>();
    PageManager.publishPagesHookForTesting = () -> {
      if (Thread.currentThread() != writer.get())
        return;
      paused.countDown();
      await(resume);
    };
    final Future<?> commit = executor.submit(() -> {
      database.begin();
      final Vertex hub = rids[0].asVertex();
      final Vertex far = newNeighbour ? database.newVertex(farType).set("id", NEW_ID).save() : rids[1].asVertex();
      neighbour.set(far.getIdentity());
      edge.set((lightweight ? hub.newLightEdge("R", far) : hub.newEdge("R", far)).getIdentity());
      writer.set(Thread.currentThread());
      database.commit();
    });
    assertThat(paused.await(WAIT_S, TimeUnit.SECONDS)).isTrue();

    boolean reached = false;
    NeedRetryException conflict = null;
    try {
      release.set(resume);
      held.set(commit);
      database.begin();
      final Vertex hub = rids[0].asVertex();
      final Edge visible = edgeOf(hub, Vertex.DIRECTION.OUT, neighbour.get(), edge.get(), lightweight);
      reached = visible != null && (newNeighbour ?
          !database.existsRecord(neighbour.get()) :
          count(neighbour.get().asVertex(), Vertex.DIRECTION.IN) == 1);
      if (reached)
        try {
          removal.run(hub, visible);
          release(resume, commit);
          database.commit();
        } catch (final NeedRetryException e) {
          conflict = e;
        }
    } finally {
      release.set(null);
      release(resume, commit);
      PageManager.publishPagesHookForTesting = null;
      if (database.isTransactionActive())
        database.rollback();
    }
    if (!reached)
      return false;

    // What decides: whatever the first attempt answered, no entry names an edge that is not there
    assertConsistent();
    assertThat(conflict).as("the removal read half of a commit").isNotNull();

    // The retry, with the commit visible as a whole, does what was asked, and nothing else to the relationships
    final List<String> expected = relationships();
    final String far = farType + ":" + (newNeighbour ? NEW_ID : round);
    final String hub = "hub:" + round;
    assertThat(expected).contains(hub + "->" + far, hub + "->hub:" + OTHER_ID, "hub:" + OTHER_ID + "->" + hub);
    if (outcome == Outcome.ALL_BUT_THE_EDGE)
      expected.remove(hub + "->" + far);
    else if (outcome == Outcome.NONE_OF_THE_HUB)
      expected.removeIf(relationship -> relationship.startsWith(hub + "->") || relationship.endsWith("->" + hub));
    database.transaction(() -> {
      final Vertex vertex = rids[0].asVertex();
      removal.run(vertex, edgeOf(vertex, Vertex.DIRECTION.OUT, neighbour.get(), edge.get(), lightweight));
    });
    assertConsistent();
    assertThat(relationships()).containsExactlyInAnyOrderElementsOf(expected);
    return true;
  }

  /** Every relationship as {@code source->destination}, named by what a move or a label write keeps. */
  private List<String> relationships() {
    final List<String> result = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet vertices = database.query("sql", "SELECT FROM V")) {
        while (vertices.hasNext()) {
          final Vertex vertex = vertices.next().getVertex().orElseThrow();
          for (final Vertex neighbour : vertex.getVertices(Vertex.DIRECTION.OUT, "R"))
            result.add(name(vertex) + "->" + name(neighbour));
        }
      }
    }, false);
    return result;
  }

  private static String name(final Vertex vertex) {
    return (vertex.getTypeName().startsWith("Far") ? vertex.getTypeName() : "hub") + ":" + vertex.getInteger("id");
  }

  private long count(final String cypher) {
    try (final ResultSet result = database.query("opencypher", cypher)) {
      return result.next().<Number>getProperty("c").longValue();
    }
  }

  private static Edge edgeOf(final Vertex vertex, final Vertex.DIRECTION direction, final RID neighbour, final RID rid,
      final boolean lightweight) {
    try {
      for (final Edge edge : vertex.getEdges(direction, "R"))
        if (neighbour.equals(edge.getIn()) && (lightweight ? edge.getIdentity().getPosition() < 0 : rid.equals(edge.getIdentity()))) {
          edge.toMap();
          return edge;
        }
    } catch (final NeedRetryException | RecordNotFoundException e) {
      // The edge record itself is not visible yet: another state, refused already
    }
    return null;
  }

  private static int count(final Vertex vertex, final Vertex.DIRECTION direction) {
    int count = 0;
    for (final Vertex ignored : vertex.getVertices(direction, "R"))
      ++count;
    return count;
  }

  private void assertConsistent() {
    try (final ResultSet check = database.command("sql", "CHECK DATABASE")) {
      final Result result = check.next();
      assertThat(result.<Object>getProperty("warnings").toString()).isEqualTo("[]");
      assertThat(((Number) result.getProperty("invalidLinks")).longValue()).isZero();
      assertThat(((Number) result.getProperty("totalErrors")).longValue()).isZero();
    }
  }

  private static void release(final CountDownLatch resume, final Future<?> commit) {
    resume.countDown();
    try {
      commit.get(WAIT_S, TimeUnit.SECONDS);
    } catch (final Exception e) {
      throw new IllegalStateException("The held commit did not end", e);
    }
  }

  private static void await(final CountDownLatch latch) {
    try {
      if (!latch.await(WAIT_S, TimeUnit.SECONDS))
        throw new IllegalStateException("The held commit was not released");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
