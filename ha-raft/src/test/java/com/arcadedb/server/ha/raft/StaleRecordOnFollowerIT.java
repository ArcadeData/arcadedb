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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Iterator;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * Java code on a follower holds a record while the leader changes the type of it, and saves it in a later transaction: the constraints and
 * the triggers of then were the ones the save obeyed (issue #16329). The transaction begins after the change, so the leader accepts it, and
 * what it lacks is lacking on every server.
 */
class StaleRecordOnFollowerIT extends BaseRaftHATest {
  private static final String TYPE = "Issue16329";
  private static final String LOG  = "Issue16329Log";

  private int      follower;
  private Database leaderDb;
  private Database followerDb;
  private RID      vertex;
  private RID      edge;

  @Override
  protected int getServerCount() {
    return 3;
  }

  /** Refused, and accepted when the constraint went; {@code id} is a property of the record that the write leaves alone. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MAX 100      | ALTER PROPERTY Issue16329.n MAX 10         | 11 | true",
      "MAX 10       | ALTER PROPERTY Issue16329.n MAX 100        | 11 | false",
      "MIN 0        | ALTER PROPERTY Issue16329.n MIN 3          | 2  | true",
      "READONLY false | ALTER PROPERTY Issue16329.n READONLY true | 6 | true",
      "MAX 100      | CREATE PROPERTY Issue16329.m INTEGER (mandatory true) | 6 | true" })
  @Timeout(240)
  void aRecordOfAnEarlierTransactionIsHeldToTheConstraintsOfNow(final String before, final String change, final int value,
      final boolean refused) throws Exception {
    createRecords();
    onLeader("ALTER PROPERTY " + TYPE + ".n " + before);
    if (change.contains("mandatory"))
      // the records the leader has must meet it, and the one the follower holds is older than that too
      onLeader("DELETE FROM " + TYPE);
    final Document loaded = change.contains("mandatory") ? null : load();
    final MutableDocument created = followerDb.newVertex(TYPE).set("n", value);
    onLeader(change);

    if (loaded != null)
      assertOutcome(refused, catchThrowable(() -> followerDb.transaction(() -> loaded.modify().set("n", value).save(), false, 1)));
    if (!change.contains("READONLY"))
      assertOutcome(refused, catchThrowable(() -> followerDb.transaction(created::save, false, 1)));
    if (loaded != null)
      onEveryServer(db -> assertThat(db.lookupByRID(vertex, true).asDocument().getInteger("n")).isEqualTo(refused ? 5 : value));
  }

  @ParameterizedTest
  @CsvSource({ "BEFORE,CREATE", "AFTER,CREATE", "BEFORE,UPDATE", "AFTER,UPDATE", "BEFORE,DELETE", "AFTER,DELETE" })
  @Timeout(240)
  void aRecordOfAnEarlierTransactionFiresTheTriggersOfNow(final String timing, final String event) throws Exception {
    createRecords();
    final Document loaded = load();
    final MutableDocument created = followerDb.newVertex(TYPE).set("n", 1);
    final MutableDocument createdToo = followerDb.newVertex(TYPE).set("n", 1);
    onLeader("CREATE TRIGGER audit16329 " + timing + " " + event + " ON TYPE " + TYPE + " EXECUTE SQL 'INSERT INTO " + LOG + " SET what = 1'");

    if (event.equals("DELETE"))
      // the vertex loaded and not changed since
      followerDb.transaction(loaded::delete, false, 1);
    else
      followerDb.transaction(() -> write(event, loaded, created), false, 1);
    onEveryServer(db -> assertThat(count(db)).isEqualTo(1));
    if (event.equals("DELETE"))
      return;

    // of after the first update, and of before the trigger goes
    final Document loadedToo = load();
    onLeader("DROP TRIGGER audit16329");
    followerDb.transaction(() -> write(event, loadedToo, createdToo), false, 1);
    onEveryServer(db -> assertThat(count(db)).isEqualTo(1));
  }

  /** The transaction was open: the trigger runs in it, and its commit is refused for the schema change as it always was. */
  @Test
  @Timeout(240)
  void anOpenTransactionFiresTheTriggersOfNow() throws Exception {
    createRecords();
    followerDb.begin();
    try {
      final Document loaded = load();
      loaded.modify().set("n", 6).save();
      onLeader("CREATE TRIGGER audit16329 BEFORE UPDATE ON TYPE " + TYPE + " EXECUTE SQL 'INSERT INTO " + LOG + " SET what = 1'");
      loaded.modify().set("n", 7).save();
      assertThat(count(followerDb)).isEqualTo(1);
      final Throwable refusal = catchThrowable(followerDb::commit);
      assertThat(CauseChain.find(refusal, ConcurrentModificationException.class)).as("got %s", refusal).isNotNull();
    } finally {
      if (followerDb.isTransactionActive())
        followerDb.rollback();
    }
    onEveryServer(db -> assertThat(count(db)).isZero());
  }

  @Test
  @Timeout(240)
  void anEdgeIsHeldToItsTypeAndAJavaListenerStays() throws Exception {
    createRecords();
    final Edge loaded = followerDb.lookupByRID(edge, true).asEdge();
    final Document vertexLoaded = load();
    final AtomicInteger updates = new AtomicInteger();
    followerDb.getSchema().getType(TYPE).getEvents().registerListener((AfterRecordUpdateListener) record -> updates.incrementAndGet());
    onLeader("ALTER PROPERTY " + TYPE + "Edge.n MAX 10");

    assertOutcome(true, catchThrowable(() -> followerDb.transaction(() -> loaded.modify().set("n", 11).save(), false, 1)));
    followerDb.transaction(() -> loaded.modify().set("n", 9).save(), false, 1);
    onEveryServer(db -> assertThat(db.lookupByRID(edge, true).asEdge().getInteger("n")).isEqualTo(9));

    followerDb.transaction(() -> vertexLoaded.modify().set("n", 6).save(), false, 1);
    assertThat(updates.get()).as("a record loaded before").isEqualTo(1);
    followerDb.transaction(() -> load().modify().set("n", 7).save(), false, 1);
    assertThat(updates.get()).as("a record loaded after").isEqualTo(2);
  }

  /** An embedded document is stored with the name of its type, in a property its owner declares or not. */
  @Test
  @Timeout(240)
  void anEmbeddedDocumentIsStoredUnderTheNameItsTypeHasNow() throws Exception {
    createRecords();
    onLeader("CREATE DOCUMENT TYPE " + TYPE + "Emb", "CREATE PROPERTY " + TYPE + ".declared EMBEDDED");
    final MutableVertex created = followerDb.newVertex(TYPE);
    created.newEmbeddedDocument(TYPE + "Emb", "declared").set("x", 1);
    created.newEmbeddedDocument(TYPE + "Emb", "undeclared").set("x", 1);
    onLeader("ALTER TYPE " + TYPE + "Emb NAME " + TYPE + "Emb2");
    followerDb.transaction(created::save, false, 1);

    onEveryServer(db -> {
      final Document stored = db.lookupByRID(created.getIdentity(), true).asDocument();
      for (final String property : new String[] { "declared", "undeclared" })
        assertThat(stored.getEmbedded(property).getTypeName()).as(property).isEqualTo(TYPE + "Emb2");
    });
  }

  /** Refused on every server, where a follower took the record for one of the type that got the bucket (issue #16348). */
  @Test
  @Timeout(240)
  void aRecordWhoseBucketWentToAnotherTypeIsRefused() throws Exception {
    createRecords();
    onLeader("CREATE VERTEX TYPE " + TYPE + "Other BUCKETS 1");
    final Document onFollower = load();
    final Document onTheLeader = leaderDb.lookupByRID(vertex, true).asDocument();
    final String bucket = leaderDb.getSchema().getBucketById(vertex.getBucketId()).getName();
    final JSONObject groups = grantTypeToEveryGroup();
    try {
      onLeader("ALTER TYPE " + TYPE + " BUCKET -" + bucket, "ALTER TYPE " + TYPE + "Other BUCKET +" + bucket);
    } finally {
      for (final String name : groups.keySet())
        leaderSecurity().saveGroupClusterWide("*", name, groups.getJSONObject(name));
    }

    final String refusal = "refusing to dispatch it to the listeners of the wrong type";
    assertThat(catchThrowable(() -> leaderDb.transaction(() -> onTheLeader.modify().set("n", 6).save(), false, 1)))
        .hasStackTraceContaining(refusal);
    assertThat(catchThrowable(() -> followerDb.transaction(() -> onFollower.modify().set("n", 6).save(), false, 1)))
        .hasStackTraceContaining(refusal);
    assertThat(catchThrowable(() -> followerDb.transaction(onFollower::delete, false, 1))).hasStackTraceContaining(refusal);

    followerDb.transaction(() -> load().modify().set("n", 7).save(), false, 1);
    onEveryServer(db -> {
      final Document stored = db.lookupByRID(vertex, true).asDocument();
      assertThat(stored.getTypeName()).isEqualTo(TYPE + "Other");
      assertThat(stored.getInteger("n")).isEqualTo(7);
    });
  }

  /** A server detaches a bucket that holds records only from a type no group restricts. Returns the groups as they were. */
  private JSONObject grantTypeToEveryGroup() {
    final JSONObject groups = leaderSecurity().groupsToJSON().getJSONObject("databases").getJSONObject("*").getJSONObject("groups").copy();
    for (final String name : groups.keySet()) {
      final JSONObject group = groups.getJSONObject(name).copy();
      final JSONObject types = group.getJSONObject("types", new JSONObject());
      types.put(TYPE, new JSONObject().put("access",
          new JSONArray().put("createRecord").put("readRecord").put("updateRecord").put("deleteRecord")));
      leaderSecurity().saveGroupClusterWide("*", name, group.put("types", types));
    }
    return groups;
  }

  private ServerSecurity leaderSecurity() {
    return getServer(requireLeaderIndex()).getSecurity();
  }

  private static void write(final String event, final Document loaded, final MutableDocument created) {
    if (event.equals("CREATE"))
      created.save();
    else
      loaded.modify().set("n", loaded.getInteger("n") + 1).save();
  }

  private static void assertOutcome(final boolean refused, final Throwable outcome) {
    if (refused)
      assertThat(CauseChain.find(outcome, ValidationException.class)).as("got %s", outcome).isNotNull();
    else
      assertThat(outcome).isNull();
  }

  private void createRecords() throws Exception {
    final int leader = requireLeaderIndex();
    follower = firstFollowerOf(leader);
    leaderDb = getServerDatabase(leader, getDatabaseName());
    followerDb = getServerDatabase(follower, getDatabaseName());
    onLeader("CREATE DOCUMENT TYPE " + LOG, "CREATE VERTEX TYPE " + TYPE + " BUCKETS 1", "CREATE PROPERTY " + TYPE + ".n INTEGER",
        "CREATE EDGE TYPE " + TYPE + "Edge", "CREATE PROPERTY " + TYPE + "Edge.n INTEGER");
    leaderDb.transaction(() -> {
      final MutableVertex from = leaderDb.newVertex(TYPE).set("n", 5).save();
      vertex = from.getIdentity();
      edge = from.newEdge(TYPE + "Edge", from, "n", 5).getIdentity();
    });
    waitForReplicationIsCompleted(follower);

    // Without the capability of every peer a transaction does not state where it was prepared, and is not refused for a schema change
    final RaftHAServer raft = getRaftPlugin(follower).getRaftHAServer();
    await().atMost(60, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS).until(() -> {
      raft.peersMissingCapabilityNow(PeerCapabilities.TX_PREPARED_AT_INDEX);
      return raft.allPeersSupport(PeerCapabilities.TX_PREPARED_AT_INDEX);
    });
  }

  private void onLeader(final String... statements) {
    for (final String statement : statements)
      leaderDb.command("sql", statement).close();
    waitForReplicationIsCompleted(follower);
  }

  /** The records of the log, read one by one: {@code countType()} answers from a counter. */
  private static long count(final Database database) {
    long count = 0;
    for (final Iterator<Record> it = database.iterateType(LOG, false); it.hasNext(); it.next())
      count++;
    return count;
  }

  private Document load() {
    return followerDb.lookupByRID(vertex, true).asDocument();
  }

  private interface Check {
    void of(Database database);
  }

  private void onEveryServer(final Check check) {
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS)
          .untilAsserted(() -> check.of(getServerDatabase(server, getDatabaseName())));
    }
  }
}
