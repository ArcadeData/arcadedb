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

import com.arcadedb.TestHelper;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the page merge of a READ_COMMITTED commit that another transaction committed to the same pages after it
 * began: a read made before the concurrent commit was a valid read and the commit merges, a read of an image already stale when it
 * was made still refuses the merge (see {@link ReadOwnStalePageTest}), and transactions that share no record are never refused
 * because they wrote the same pages.
 */
class ConcurrentCommitPageMergeTest extends TestHelper {
  /*
   * Issue #13572: under READ_COMMITTED, a transaction that inserts a record and then reads the page it wrote (a scan of the type in the
   * same statement, {@code CREATE (n:Sku) WITH n MATCH (x:Sku) RETURN count(x)}) was refused at commit whenever another transaction had
   * committed an insert into the same page afterwards. The read was served from the transaction's own image of the page, and #11590
   * held every such read against the slot merge. But nobody had committed to the page when the read happened: the image was the
   * committed page plus the transaction's own write, so the read was a valid READ_COMMITTED read and a commit landing after it is an
   * ordinary phantom. Only a read of an image that was already stale when it was made must refuse the merge; ReadOwnStalePageTest
   * keeps that side.
   */
  private static final int THREADS = 4;

  private static final int ROUNDS  = 10;

  // Regression: #13572
  @Test
  void scanOfTheWrittenPageBeforeAConcurrentInsertStillMerges() throws Exception {
    createSkuType();

    database.begin();
    final RID own = database.newVertex("Sku").set("id", 1).save().getIdentity();
    assertThat(scanCountOfSku()).isEqualTo(2L);
    final RID other = commitFromAnotherThread("CREATE (n:Sku {id: 2}) RETURN n");
    assertThat(pageOf(other)).as("the concurrent insert lands on the page the transaction wrote and scanned").isEqualTo(pageOf(own));
    database.commit();

    assertThat(idsOfSku()).containsExactly(0, 1, 2);
  }

  // Regression: #15843
  /**
   * A transaction whose only write to a page is a record it creates and deletes again changes nothing on that page. When a
   * concurrent commit to the same page forces the disjoint-slot merge, the replay skips the created-and-deleted slot, so the
   * rebased page is unchanged and must not be committed: committing it advanced the page version on the leader while the
   * followers never received that version, and the next commit to the page reached them as a WAL version gap.
   */
  @Test
  void aCreatedAndDeletedRecordDoesNotAdvanceThePageVersionWhenMerged() throws Exception {
    final RID seed = createSkuType();

    database.begin();
    final MutableVertex own = database.newVertex("Sku").set("id", 1).save();
    assertThat(pageOf(own.getIdentity())).isEqualTo(pageOf(seed));
    own.delete();
    commitFromAnotherThread("MATCH (n:Sku {id: 0}) SET n.id = 10 RETURN n");
    final int versionAfterConcurrentCommit = pageVersionOf(seed);
    database.commit();

    assertThat(pageVersionOf(seed)).as("a merge that replayed no change must not advance the page version")
        .isEqualTo(versionAfterConcurrentCommit);
    assertThat(idsOfSku()).containsExactly(10);
  }

  // Regression: #15843
  /** The other half: a replay that skips a created-and-deleted record and still writes another one is committed. */
  @Test
  void aCreatedAndDeletedRecordDoesNotDropTheOtherChangesOfThePageWhenMerged() throws Exception {
    final RID seed = createSkuType();

    database.begin();
    final MutableVertex discarded = database.newVertex("Sku").set("id", 1).save();
    final RID kept = database.newVertex("Sku").set("id", 2).save().getIdentity();
    assertThat(pageOf(kept)).isEqualTo(pageOf(seed));
    discarded.delete();
    commitFromAnotherThread("MATCH (n:Sku {id: 0}) SET n.id = 10 RETURN n");
    final int versionAfterConcurrentCommit = pageVersionOf(seed);
    database.commit();

    assertThat(pageVersionOf(seed)).as("the merge wrote a record on the page").isEqualTo(versionAfterConcurrentCommit + 1);
    assertThat(idsOfSku()).containsExactly(2, 10);
  }

  // Regression: #15843
  /**
   * The same with a relationship: the pages of the relationship type and of the edge lists are rebased too, and every page the
   * commit publishes must be in its WAL record, or the followers of a cluster miss a version of it.
   */
  @Test
  void aCreatedAndDeletedRelationshipPublishesOnlyThePagesOfItsWalRecordWhenMerged() throws Exception {
    createGraph();
    // room in the edge lists of 1 and 2, so the relationship is appended to committed chunks
    database.transaction(() -> database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:E]->(b)").close());

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}), (b:V {id: 2}) CREATE (a)-[:E {tmp: true}]->(b)").close();
    database.command("opencypher", "MATCH (:V {id: 1})-[e:E {tmp: true}]->(:V {id: 2}) DELETE e").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 0}), (b:V {id: 5}) CREATE (a)-[:E]->(b)");

    final Map<PageId, Integer> before = pageVersions();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final TransactionContext.TransactionPhase1 phase1 = tx.commit1stPhase(true);
    final Set<PageId> logged = new HashSet<>();
    if (phase1 != null) {
      for (final MutablePage page : phase1.modifiedPages) {
        assertThat(page.getModifiedRangeCount()).as("page %s carries a change", page.getPageId()).isPositive();
        logged.add(page.getPageId());
      }
      tx.commit2ndPhase(phase1);
    } else
      tx.concludeCommitWithoutPublishing();

    pageVersions().forEach((pageId, version) -> {
      if (!version.equals(before.get(pageId)))
        assertThat(logged).as("the version of a page moves only with its WAL record").contains(pageId);
    });
    assertThat(valueOf("MATCH (:V {id: 1})-[e:E]->(:V {id: 2}) RETURN count(e) AS v")).isEqualTo(1L);
    assertThat(valueOf("MATCH (:V {id: 0})-[e:E]->(:V {id: 5}) RETURN count(e) AS v")).isEqualTo(2L);
  }

  // Regression: #13572
  @Test
  void readOfARecordBeforeAConcurrentUpdateOfItStillMerges() throws Exception {
    final RID seed = createSkuType();

    database.begin();
    final RID own = database.newVertex("Sku").set("id", 1).save().getIdentity();
    assertThat(pageOf(own)).isEqualTo(pageOf(seed));
    assertThat(seed.asVertex(true).getInteger("id")).isZero();
    commitFromAnotherThread("MATCH (n:Sku {id: 0}) SET n.id = 10 RETURN n");
    database.commit();

    assertThat(idsOfSku()).containsExactly(1, 10);
  }

  // Regression: #13572
  /** The order of #11590 still refuses: a scan made AFTER the concurrent insert committed misses it, so the merge must not run. */
  @Test
  void scanOfTheWrittenPageAfterAConcurrentInsertIsStillRefused() throws Exception {
    createSkuType();

    database.begin();
    final RID own = database.newVertex("Sku").set("id", 1).save().getIdentity();
    final RID other = commitFromAnotherThread("CREATE (n:Sku {id: 2}) RETURN n");
    assertThat(pageOf(other)).isEqualTo(pageOf(own));
    assertThat(scanCountOfSku()).as("the scan of the transaction's own image misses the concurrent insert").isEqualTo(2L);

    Throwable failure = null;
    try {
      database.commit();
    } catch (final ConcurrentModificationException e) {
      failure = e;
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(failure).as("a commit must not rest on a scan that missed a record committed before it")
        .isInstanceOf(ConcurrentModificationException.class);
    assertThat(idsOfSku()).containsExactly(0, 2);
  }

  // Regression: #13572
  /** Same as above for a record read by RID after a concurrent commit changed it: the stale read still refuses the merge. */
  @Test
  void readOfARecordAfterAConcurrentUpdateOfItIsStillRefused() throws Exception {
    final RID seed = createSkuType();

    database.begin();
    final RID own = database.newVertex("Sku").set("id", 1).save().getIdentity();
    assertThat(pageOf(own)).isEqualTo(pageOf(seed));
    commitFromAnotherThread("MATCH (n:Sku {id: 0}) SET n.id = 10 RETURN n");
    final int read = seed.asVertex(true).getInteger("id");

    Throwable failure = null;
    try {
      database.commit();
    } catch (final ConcurrentModificationException e) {
      failure = e;
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    if (failure == null)
      assertThat(read).as("a transaction that commits must have read the value committed before its read").isEqualTo(10);
    else
      assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
  }

  // Regression: #13572
  /** The reproduction of the issue: every transaction writes and reads before any of them commits, and all of them commit. */
  @Test
  void concurrentCreatesThatReadTheirLabelInTheSameStatementAllCommit() throws Exception {
    runConcurrentRounds("CREATE (n:Sku {id: $id}) WITH n MATCH (x:Sku) RETURN count(x) AS c");
  }

  // Regression: #13572
  /** The Spring Data shape the issue reduces from. */
  @Test
  void concurrentSpringDataSavesAllCommit() throws Exception {
    runConcurrentRounds("OPTIONAL MATCH (hlp:Sku) WHERE id(hlp) = $rid WITH hlp WHERE hlp IS NULL "
        + "CREATE (sku:Sku) SET sku.id = $id RETURN sku "
        + "UNION MATCH (sku:Sku) WHERE id(sku) = $rid SET sku.id = $id RETURN sku");
  }

  private void runConcurrentRounds(final String statement) throws Exception {
    createSkuType();

    final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
    for (int round = 0; round < ROUNDS; round++) {
      final CyclicBarrier written = new CyclicBarrier(THREADS);
      final Thread[] threads = new Thread[THREADS];
      final int base = round * THREADS;
      for (int t = 0; t < THREADS; t++) {
        final int id = base + t + 1;
        threads[t] = new Thread(() -> {
          try {
            database.begin();
            try {
              database.command("opencypher", statement, Map.of("id", id, "rid", "#999:999")).close();
              written.await(30, TimeUnit.SECONDS);
              database.commit();
            } finally {
              if (database.isTransactionActive())
                database.rollback();
            }
          } catch (final Throwable e) {
            failures.add(e);
          }
        });
        threads[t].start();
      }
      for (final Thread thread : threads)
        thread.join();
    }

    assertThat(failures).as("concurrent creates of unrelated nodes must all commit").isEmpty();
    final List<Object> ids = idsOfSku();
    assertThat(ids).hasSize(THREADS * ROUNDS + 1);
    assertThat(new HashSet<>(ids)).hasSize(THREADS * ROUNDS + 1);
  }

  /** Type Sku in one bucket, with one committed record (id 0) so its page 0 exists and every transaction can insert into it. */
  private RID createSkuType() {
    final RID[] seed = new RID[1];
    database.transaction(() -> {
      database.getSchema().createVertexType("Sku", 1).createProperty("id", Type.INTEGER);
      seed[0] = database.newVertex("Sku").set("id", 0).save().getIdentity();
    });
    return seed[0];
  }

  private long scanCountOfSku() {
    long counted = 0;
    for (final Iterator<Record> it = database.iterateType("Sku", false); it.hasNext(); it.next())
      counted++;
    return counted;
  }

  private long pageOf(final RID rid) {
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
    return rid.getPosition() / bucket.getMaxRecordsInPage();
  }

  private int pageVersionOf(final RID rid) throws Exception {
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
    final DatabaseInternal db = (DatabaseInternal) database;
    final PageId pageId = new PageId(db, rid.getBucketId(), (int) pageOf(rid));
    return db.getPageManager().getMostRecentVersionOfPage(pageId, bucket.getPageSize());
  }

  /** The committed version of every bucket page of the database. */
  private Map<PageId, Integer> pageVersions() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final Map<PageId, Integer> versions = new HashMap<>();
    for (final Bucket b : database.getSchema().getBuckets()) {
      final LocalBucket bucket = (LocalBucket) b;
      for (int i = 0; i < bucket.getTotalPages(); i++) {
        final PageId pageId = new PageId(db, bucket.getFileId(), i);
        versions.put(pageId, db.getPageManager().getMostRecentVersionOfPage(pageId, bucket.getPageSize()));
      }
    }
    return versions;
  }

  private List<Object> idsOfSku() {
    final List<Object> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT id FROM Sku ORDER BY id")) {
      while (rs.hasNext())
        ids.add(rs.next().getProperty("id"));
    }
    return ids;
  }

  /**
   * Runs and commits the openCypher {@code command} in a transaction of another thread, so it is committed before the caller goes on;
   * returns the RID of the node it returns.
   */
  private RID commitFromAnotherThread(final String command) throws InterruptedException {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final AtomicReference<RID> returned = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        database.transaction(() -> {
          try (final ResultSet rs = database.command("opencypher", command)) {
            returned.set(rs.next().getIdentity().orElseThrow());
          }
        });
      } catch (final Throwable e) {
        error.set(e);
      }
    });
    thread.start();
    thread.join();
    assertThat(error.get()).isNull();
    return returned.get();
  }

  /*
   * Issue #12642: a vertex a transaction read off its own image of a page, whose edge-list head a concurrent transaction moved, was
   * a stale read whether or not anything read that head: the page merge refused the commit. A {@code MATCH (a {uuid: ..})} that binds
   * the vertex a relationship is then created from reads what the vertex is, not its lists, so a concurrent relationship load on
   * shared vertices lost most of its commits to it. The head is a stale read only when a traversal read it, which the transaction
   * records (#12320). It is stale only when it was read after the concurrent commit: a head read before it was the committed one, a
   * valid READ_COMMITTED read, and the move is then an ordinary phantom (#13572, {@link #aTraversalReadBeforeTheHeadMovedStillMerges()}).
   */
  // Regression: #12642
  @Test
  void aVertexReadForItsPropertiesIsCurrentWhenOnlyAnUnreadHeadMoved() throws Exception {
    createGraph();

    database.begin();
    // the transaction writes the page, then reads another vertex of it from that image
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    assertThat(valueOf("MATCH (a:V {id: 2}) RETURN a.id AS v")).isEqualTo(2);
    // a concurrent transaction gives vertex 2 its first incoming relationship: its IN head moves
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");
    database.commit();

    assertThat(valueOf("MATCH (a:V {id: 1}) RETURN a.f AS v")).isEqualTo(1L);
    assertThat(valueOf("MATCH (b:V {id: 2})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(1L);
  }

  // Regression: #12642
  @Test
  void aVertexWhoseMovedHeadATraversalReadIsStillRefused() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");
    // the traversal reads the IN head of vertex 2 off the transaction's image, which misses the move committed before: a stale decision
    // on its incoming relationships (a read made before that commit would be current, #13572)
    assertThat(valueOf("MATCH (b:V {id: 2})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(0L);

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(valueOf("MATCH (a:V {id: 1}) RETURN a.f AS v")).isNull();
  }

  // Regression: #12642
  @Test
  void aVertexThisTransactionWritesIsStillRefusedWhenAConcurrentTransactionMovedItsHead() throws Exception {
    createGraph();

    database.begin();
    // the vertex itself is written: its slot is replayed by the merges, not checked as a read, and two writers of one record conflict
    database.command("opencypher", "MATCH (a:V {id: 2}) SET a.f = 1").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(valueOf("MATCH (a:V {id: 2}) RETURN a.f AS v")).isNull();
    assertThat(valueOf("MATCH (b:V {id: 2})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(1L);
  }

  // Regression: #12642
  @Test
  void aVertexReadForItsPropertiesIsCurrentWhenOnlyAnUnreadOutgoingHeadMoved() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    assertThat(valueOf("MATCH (a:V {id: 2}) RETURN a.id AS v")).isEqualTo(2);
    // a concurrent transaction gives vertex 2 its first outgoing relationship: its OUT head moves
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 2}), (b:V {id: 3}) CREATE (a)-[:E]->(b)");
    database.commit();

    assertThat(valueOf("MATCH (a:V {id: 1}) RETURN a.f AS v")).isEqualTo(1L);
    assertThat(valueOf("MATCH (a:V {id: 2})-[e:E]->() RETURN count(e) AS v")).isEqualTo(1L);
  }

  // Regression: #12642
  @Test
  void aVertexWhoseMovedOutgoingHeadATraversalReadIsStillRefused() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 2}), (b:V {id: 3}) CREATE (a)-[:E]->(b)");
    assertThat(valueOf("MATCH (a:V {id: 2})-[e:E]->() RETURN count(e) AS v")).isEqualTo(0L);

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(valueOf("MATCH (a:V {id: 1}) RETURN a.f AS v")).isNull();
  }

  // Regression: #12642
  @Test
  void anAppendToTheOtherListDoesNotMakeAnUnreadMovedHeadStale() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    // vertex 0 has an outgoing chunk with room: the new relationship is appended to it, the vertex itself is not written
    database.command("opencypher", "MATCH (a:V {id: 0}), (b:V {id: 4}) CREATE (a)-[:E]->(b)").close();
    // a concurrent transaction gives vertex 0 its first incoming relationship: its IN head moves, its OUT list nobody else touched
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 0}) CREATE (a)-[:E]->(b)");
    database.commit();

    assertThat(valueOf("MATCH (a:V {id: 1}) RETURN a.f AS v")).isEqualTo(1L);
    assertThat(valueOf("MATCH (a:V {id: 0})-[e:E]->() RETURN count(e) AS v")).isEqualTo(2L);
    assertThat(valueOf("MATCH (a:V {id: 0})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(1L);
  }

  // Regression: #12642
  @Test
  void anAppendToTheOtherListDoesNotMakeATraversedMovedHeadCurrent() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    database.command("opencypher", "MATCH (a:V {id: 0}), (b:V {id: 4}) CREATE (a)-[:E]->(b)").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 0}) CREATE (a)-[:E]->(b)");
    // the incoming list of vertex 0 is read: its outgoing appends do not make that read current
    assertThat(valueOf("MATCH (b:V {id: 0})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(0L);

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(valueOf("MATCH (a:V {id: 0})-[e:E]->() RETURN count(e) AS v")).isEqualTo(1L);
  }

  // Regression: #12642
  @Test
  void aCountOfTheEdgesReadsTheHeadAndIsRefused() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");
    final Vertex vertex = vertexOf(2);
    assertThat(vertex.countEdges(Vertex.DIRECTION.IN)).isZero();

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
  }

  // Regression: #12642
  @Test
  void aTraversalOfAnUnsavedModifiedCopyReadsTheHeadAndIsRefused() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    // the copy is built from the transaction's own image of the page, traversed, and never saved
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");
    final MutableVertex copy = vertexOf(2).modify();
    assertThat(copy.countEdges(Vertex.DIRECTION.IN)).isZero();

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
  }

  // Regression: #12642
  @Test
  void aTraversalOfAVertexReloadedFromTheOwnImageReadsTheHeadAndIsRefused() throws Exception {
    createGraph();

    database.begin();
    // read before the transaction holds the page: the content is not the transaction's image of it
    final Vertex vertex = vertexOf(2);
    assertThat(vertex.getInteger("id")).isEqualTo(2);
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");
    // reloaded now, from the transaction's own image of the page
    vertex.reload();
    assertThat(vertex.countEdges(Vertex.DIRECTION.IN)).isZero();

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ConcurrentModificationException.class);
  }

  // Regression: #12642
  /**
   * #13572: the order of {@link #aVertexWhoseMovedHeadATraversalReadIsStillRefused()} with the concurrent commit AFTER the traversal.
   * Nobody had committed to the page when the head was read, so the count was the committed one: the move that comes after is a phantom
   * READ_COMMITTED allows, as it would be had the transaction not written the page at all, and the page still merges.
   */
  @Test
  void aTraversalReadBeforeTheHeadMovedStillMerges() throws Exception {
    createGraph();

    database.begin();
    database.command("opencypher", "MATCH (a:V {id: 1}) SET a.f = 1").close();
    assertThat(valueOf("MATCH (b:V {id: 2})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(0L);
    commitFromAnotherThreadMovedHead("MATCH (a:V {id: 3}), (b:V {id: 2}) CREATE (a)-[:E]->(b)");
    database.commit();

    assertThat(valueOf("MATCH (a:V {id: 1}) RETURN a.f AS v")).isEqualTo(1L);
    assertThat(valueOf("MATCH (b:V {id: 2})<-[e:E]-() RETURN count(e) AS v")).isEqualTo(1L);
  }

  private void createGraph() {
    database.transaction(() -> {
      // one bucket: every vertex is on the same page
      database.getSchema().createVertexType("V", 1).createProperty("id", Type.INTEGER);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "V", "id");
      database.getSchema().createEdgeType("E", 1);
      for (int i = 0; i < 6; i++)
        database.newVertex("V").set("id", i).save();
      database.command("opencypher", "MATCH (a:V {id: 0}), (x:V {id: 5}) CREATE (a)-[:E]->(x)").close();
    });
  }

  private Vertex vertexOf(final int id) {
    return database.lookupByKey("V", "id", id).next().getRecord().asVertex();
  }

  private Object valueOf(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("v");
    }
  }

  private void commitFromAnotherThreadMovedHead(final String command) throws InterruptedException {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread thread = new Thread(() -> {
      try {
        database.transaction(() -> database.command("opencypher", command).close());
      } catch (final Throwable e) {
        error.set(e);
      }
    });
    thread.start();
    thread.join();
    assertThat(error.get()).isNull();
  }

  /*
   * Two transactions that each insert records and then, before committing, grow them past what their page can host commit
   * side by side (issue #11788): no record is shared, so neither may be refused because the other wrote the same pages.
   */
  private static final int RECORDS    = 50;

  private static final int DIMENSIONS = 768;

  private void createChunkType() {
    database.command("sql", "CREATE DOCUMENT TYPE Chunk BUCKETS 1");
    // THE BUCKET HAS PAGES BOTH TRANSACTIONS REUSE
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.newDocument("Chunk").set("text", text(i)).save();
    });
  }

  // Regression: #11788
  @Test
  void twoTransactionsInsertingThenGrowingTheirOwnRecordsBothCommit() throws Exception {
    createChunkType();
    final ExecutorService other = Executors.newSingleThreadExecutor();
    try {
      for (int round = 0; round < 5; round++) {
        final int base = 1000 * (round + 1);

        // THIS THREAD: INSERT, THEN GROW, NOT COMMITTED YET
        database.begin();
        final List<RID> mine = insertThenGrow(base);

        // THE OTHER THREAD DOES THE SAME ON THE SAME PAGES AND COMMITS FIRST
        final Future<List<RID>> theirs = other.submit(() -> {
          database.begin();
          final List<RID> rids = insertThenGrow(base + 500);
          database.commit();
          return rids;
        });
        final List<RID> committedByOther = theirs.get(60, TimeUnit.SECONDS);

        try {
          database.commit();
        } catch (final ConcurrentModificationException e) {
          throw new AssertionError("Round " + round + ": no record is shared, the commit must not be refused (issue #11788)", e);
        }

        database.begin();
        for (final List<RID> rids : List.of(mine, committedByOther))
          for (final RID rid : rids) {
            final double[] emb = (double[]) rid.asDocument().get("emb");
            assertThat(emb).as("record %s", rid).hasSize(DIMENSIONS);
            assertThat(emb[DIMENSIONS - 1]).isEqualTo(rid.asDocument().getInteger("n") + DIMENSIONS - 1.0);
          }
        database.rollback();
      }
    } finally {
      other.shutdownNow();
    }
    assertThat(database.countType("Chunk", false)).isEqualTo(20 + 5 * 2 * RECORDS);
  }

  // Regression: #11788
  /**
   * The workload of the report: several writers, each transaction inserting its records and then growing them. It refused
   * three commits out of four; the handful a run may still refuse (a page that filled between the claim and the commit) is
   * what the bound leaves room for.
   */
  @Test
  void concurrentWritersInsertingThenGrowingAreNotRefusedByEachOther() throws Exception {
    createChunkType();
    final int writers = 4;
    final int transactionsPerWriter = 40;
    final AtomicInteger committed = new AtomicInteger();
    final AtomicInteger refused = new AtomicInteger();
    final ExecutorService pool = Executors.newFixedThreadPool(writers);
    try {
      final List<Future<?>> futures = new ArrayList<>();
      for (int w = 0; w < writers; w++) {
        final int writer = w;
        futures.add(pool.submit(() -> {
          for (int n = 0; n < transactionsPerWriter; n++) {
            database.begin();
            try {
              insertThenGrow(1_000_000 * (writer + 1) + n * 100);
              database.commit();
              committed.incrementAndGet();
            } catch (final ConcurrentModificationException e) {
              refused.incrementAndGet();
              if (database.isTransactionActive())
                database.rollback();
            }
          }
        }));
      }
      for (final Future<?> future : futures)
        future.get(120, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }

    assertThat(committed.get() + refused.get()).isEqualTo(writers * transactionsPerWriter);
    assertThat(refused.get()).as("commits refused out of %d although no two transactions wrote the same record (issue #11788)",
        writers * transactionsPerWriter).isLessThanOrEqualTo(writers * transactionsPerWriter / 10);

    database.begin();
    long records = 0;
    for (final Iterator<Record> it = database.iterateType("Chunk", false); it.hasNext(); ) {
      final Document doc = it.next().asDocument();
      ++records;
      if (doc.has("n")) {
        final double[] emb = (double[]) doc.get("emb");
        assertThat(emb).as("record %s", doc.getIdentity()).hasSize(DIMENSIONS);
        assertThat(emb[DIMENSIONS - 1]).isEqualTo(doc.getInteger("n") + DIMENSIONS - 1.0);
      }
    }
    database.rollback();
    assertThat(records).isEqualTo(20L + (long) committed.get() * RECORDS);
  }

  private List<RID> insertThenGrow(final int base) {
    final List<MutableDocument> docs = new ArrayList<>(RECORDS);
    for (int i = 0; i < RECORDS; i++)
      docs.add(database.newDocument("Chunk").set("n", base + i).set("text", text(base + i)).save());
    final List<RID> rids = new ArrayList<>(RECORDS);
    for (final MutableDocument doc : docs) {
      final int n = doc.getInteger("n");
      final double[] emb = new double[DIMENSIONS];
      for (int d = 0; d < DIMENSIONS; d++)
        emb[d] = n + d;
      doc.set("emb", emb).save();
      rids.add(doc.getIdentity());
    }
    return rids;
  }

  private static String text(final int i) {
    return ("chunk " + i + " ").repeat(40).substring(0, 300);
  }
}
