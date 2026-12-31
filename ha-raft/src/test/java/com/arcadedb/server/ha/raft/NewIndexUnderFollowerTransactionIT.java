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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.HttpSessionManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A transaction open on a follower wrote to a type, and the leader then created an index on it (issue #16289): the follower gets the
 * index from the schema load of the replicated change, and the transaction answered through it by the committed values. The index is
 * hidden from it, as from a transaction of the leader (issue #14689), and its commit keeps the retryable refusal of issue #8686.
 */
class NewIndexUnderFollowerTransactionIT extends BaseRaftHATest {
  private static final String TYPE = "Issue16289";

  private int      leader;
  private int      follower;
  private Database leaderDb;
  private Database followerDb;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @ParameterizedTest
  @ValueSource(strings = { "NOTUNIQUE", "NOTUNIQUE_HASH" })
  @Timeout(240)
  void aTransactionOfTheJavaApiReadsItsWrites(final String indexType) throws Exception {
    createRecords();
    followerDb.begin();
    try {
      writeThroughTheJavaApi();
      createIndex(indexType);

      assertReadsItsWrites(followerDb);
      assertThat(plan(followerDb)).doesNotContain("FETCH FROM INDEX");
      assertRetryable(catchThrowable(() -> followerDb.lookupByKey(TYPE, "n", 5)));
      assertRetryable(catchThrowable(followerDb::commit));
    } finally {
      rollbackIfOpen();
    }

    // Nothing of the refused transaction is stored, and the retry is
    assertThat(ids(leaderDb, "n = 5")).isEmpty();
    followerDb.transaction(this::writeThroughTheJavaApi);
    assertEveryServerHoldsTheWrites();
    assertThat(plan(followerDb)).contains("FETCH FROM INDEX");
  }

  /** What Bolt and Postgres do with a BEGIN: the statements run on the follower and not on the leader (issue #10040). */
  @Test
  @Timeout(240)
  void aTransactionOfAClientReadsItsWrites() throws Exception {
    createRecords();
    followerDb.begin();
    try {
      ((DatabaseInternal) followerDb).getTransaction().setClientManaged(true);
      followerDb.command("sql", "INSERT INTO " + TYPE + " SET id = 2, n = 5").close();
      followerDb.command("opencypher", "MATCH (t:" + TYPE + " {id: 3}) SET t.n = 6").close();
      createIndex("NOTUNIQUE");

      assertReadsItsWrites(followerDb);
      // and its next statements find what the first ones wrote
      try (final ResultSet rs = followerDb.command("sql", "UPDATE " + TYPE + " SET n = 7 WHERE n = 5")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(1L);
      }
      assertThat(ids(followerDb, "n = 7")).containsExactly(2);
      assertRetryable(catchThrowable(followerDb::commit));
    } finally {
      rollbackIfOpen();
    }
    assertThat(ids(leaderDb, "n >= 5")).isEmpty();
  }

  @Test
  @Timeout(240)
  void anHttpSessionReadsItsWrites() throws Exception {
    createRecords();
    final HttpResponse<String> begun = post("begin", "{}", null);
    assertThat(begun.statusCode()).as(begun.body()).isBetween(200, 204);
    final String session = begun.headers().firstValue(HttpSessionManager.ARCADEDB_SESSION_ID).orElseThrow();

    query(session, "command", "INSERT INTO " + TYPE + " SET id = 2, n = 5");
    query(session, "command", "UPDATE " + TYPE + " SET n = 6 WHERE id = 3");
    assertThat(ids(leaderDb, "n >= 5")).as("the writes are local to the session").isEmpty();
    createIndex("NOTUNIQUE");

    assertThat(idsOf(query(session, "query", "SELECT id FROM " + TYPE + " WHERE n = 5"))).containsExactly(2);
    assertThat(idsOf(query(session, "query", "SELECT id FROM " + TYPE + " WHERE n = 6"))).containsExactly(3);
    assertThat(idsOf(query(session, "query", "SELECT id FROM " + TYPE + " WHERE n = 3"))).isEmpty();
    assertThat(idsOf(query(session, "query", "SELECT id FROM " + TYPE + " WHERE n > 0"))).containsExactlyInAnyOrder(1, 2, 3);

    final HttpResponse<String> committed = post("commit", "{}", session);
    assertThat(committed.statusCode()).as(committed.body()).isEqualTo(503);
    assertThat(ids(leaderDb, "n >= 5")).isEmpty();
  }

  /** The leader refuses the transactions of other nodes that a schema change overtook, not its own: this commit has to index what it holds. */
  @Test
  @Timeout(300)
  void aFollowerThatBecomesTheLeaderIndexesTheWrites() throws Exception {
    createRecords();
    followerDb.begin();
    try {
      writeThroughTheJavaApi();
      createIndex("NOTUNIQUE");

      getRaftPlugin(leader).getRaftHAServer().transferLeadership(peerIdForIndex(follower), 10_000);
      await().atMost(60, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> getRaftPlugin(follower).getRaftHAServer().isLeader());

      assertReadsItsWrites(followerDb);
      followerDb.commit();
    } finally {
      rollbackIfOpen();
    }
    assertEveryServerHoldsTheWrites();
  }

  /** The retry can find the record that holds the key: the duplicate is no final answer while the schema change alone refuses the commit. */
  @Test
  @Timeout(240)
  void aDuplicateInTheNewIndexIsRetryable() throws Exception {
    createRecords();
    followerDb.begin();
    try {
      followerDb.newVertex(TYPE).set("id", 2).set("n", 3).save();
      createIndex("UNIQUE");
      assertRetryable(catchThrowable(followerDb::commit));
    } finally {
      rollbackIfOpen();
    }

    assertThat(CauseChain.find(catchThrowable(() -> followerDb.transaction(
        () -> followerDb.newVertex(TYPE).set("id", 2).set("n", 3).save(), false, 1)), DuplicatedKeyException.class)).isNotNull();
    assertThat(ids(leaderDb, "n = 3")).containsExactly(3);
  }

  /**
   * The transaction had written nothing when the index arrived, so the index is not hidden: a record loaded before has to be indexed by its
   * save (issue #16316).
   */
  @ParameterizedTest
  @CsvSource({ "n,NOTUNIQUE", "n,UNIQUE", "m,NOTUNIQUE", "m,UNIQUE" })
  @Timeout(240)
  void aRecordLoadedBeforeTheIndexIsFoundByWhatItIsSavedWith(final String property, final String indexType) throws Exception {
    createRecords();
    followerDb.begin();
    try {
      final Document updated = load(3);
      final Document deleted = load(1);
      createIndex(property, indexType);

      updated.modify().set(property, 6).save();
      deleted.delete();
      assertThat(plan(followerDb, TYPE, property)).contains("FETCH FROM INDEX");
      assertThat(ids(followerDb, property + " = 6")).containsExactly(3);
      assertThat(ids(followerDb, "n = 1")).isEmpty();
      assertRetryable(catchThrowable(followerDb::commit));
    } finally {
      rollbackIfOpen();
    }
    assertThat(ids(leaderDb, property + " = 6")).isEmpty();
    assertThat(ids(leaderDb, "n = 1")).containsExactly(1);
  }

  /** As {@link #aFollowerThatBecomesTheLeaderIndexesTheWrites}: the commit is accepted, and what it lacks is lacking on every server. */
  @ParameterizedTest
  @CsvSource({ "n,NOTUNIQUE", "m,UNIQUE" })
  @Timeout(300)
  void aFollowerThatBecomesTheLeaderIndexesARecordLoadedBefore(final String property, final String indexType) throws Exception {
    createRecords();
    followerDb.begin();
    try {
      final Document updated = load(3);
      final Document deleted = load(1);
      createIndex(property, indexType);

      updated.modify().set(property, 6).save();
      deleted.delete();
      getRaftPlugin(leader).getRaftHAServer().transferLeadership(peerIdForIndex(follower), 10_000);
      await().atMost(60, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS)
          .until(() -> getRaftPlugin(follower).getRaftHAServer().isLeader());
      followerDb.commit();
    } finally {
      rollbackIfOpen();
    }
    assertEveryServerFinds(property, 6, 3, 1);
  }

  /**
   * The transaction begins after the index arrived, so it was prepared under the schema of the leader and is accepted without a leadership
   * change: only the record is older (issue #16316).
   */
  @ParameterizedTest
  @CsvSource({ "n,NOTUNIQUE", "m,UNIQUE" })
  @Timeout(240)
  void aRecordOfAnEarlierTransactionIsIndexedOnEveryServer(final String property, final String indexType) throws Exception {
    createRecords();
    final Document updated = load(3);
    createIndex(property, indexType);

    followerDb.transaction(() -> updated.modify().set(property, 6).save());
    assertEveryServerFinds(property, 6, 3, property.equals("n") ? 2 : 1);
  }

  /**
   * The type is found by its buckets when its name changed too: for a loaded record, and for one never saved, whose computed property (issue
   * #12592) the new index is on.
   */
  @Test
  @Timeout(240)
  void aRecordLoadedBeforeItsTypeWasRenamedIsIndexed() throws Exception {
    createRecords();
    ((DatabaseInternal) followerDb).getSchema().getEmbedded().setDerivedPropertiesProvider(
        type -> type.getIndexesByProperties("m").isEmpty() ? null : record -> record.set("m", record.getInteger("n") * 10));
    final Document loaded = load(3);
    final MutableDocument created = followerDb.newVertex(TYPE).set("id", 2).set("n", 5);
    final String renamed = TYPE + "Renamed";
    leaderDb.command("sql", "ALTER TYPE " + TYPE + " NAME " + renamed).close();
    leaderDb.command("sql", "CREATE PROPERTY " + renamed + ".m INTEGER").close();
    leaderDb.command("sql", "CREATE INDEX ON " + renamed + " (m) UNIQUE NULL_STRATEGY SKIP").close();
    waitForReplicationIsCompleted(follower);

    followerDb.transaction(() -> {
      loaded.modify().set("n", 6).save();
      created.save();
    });
    waitForReplicationIsCompleted(follower);
    for (int i = 0; i < getServerCount(); i++) {
      waitForReplicationIsCompleted(i);
      final Database db = getServerDatabase(i, getDatabaseName());
      assertThat(db.lookupByKey(renamed, "m", 60).next().asDocument().getInteger("id")).as("server %d", i).isEqualTo(3);
      assertThat(db.lookupByKey(renamed, "m", 50).next().asDocument().getInteger("id")).as("server %d", i).isEqualTo(2);
      assertThat(db.getSchema().getIndexByName(renamed + "[m]").countEntries()).as("server %d", i).isEqualTo(2);
    }
  }

  /** Every other schema change binds the index again on the follower: it is the same index, and stays in use. */
  @ParameterizedTest
  @ValueSource(strings = { "otherType", "compaction", "rename" })
  @Timeout(240)
  void anIndexThatWasThereStaysInUse(final String change) throws Exception {
    createRecords();
    if (change.equals("compaction"))
      leaderDb.getSchema().buildTypeIndex(TYPE, new String[] { "n" }).withType(Schema.INDEX_TYPE.LSM_TREE).withPageSize(4096).create();
    else
      leaderDb.command("sql", "CREATE INDEX ON " + TYPE + " (n) NOTUNIQUE").close();
    if (change.equals("compaction"))
      leaderDb.transaction(() -> {
        for (int i = 0; i < 3_000; i++)
          leaderDb.newVertex(TYPE).set("id", 100 + i).set("n", 100 + i).save();
      });
    waitForReplicationIsCompleted(follower);

    final String type = change.equals("rename") ? TYPE + "Renamed" : TYPE;
    followerDb.begin();
    try {
      writeThroughTheJavaApi();
      switch (change) {
      case "otherType" -> leaderDb.command("sql", "CREATE PROPERTY V1.issue16289 STRING").close();
      case "rename" -> leaderDb.command("sql", "ALTER TYPE " + TYPE + " NAME " + type).close();
      default -> {
        final TypeIndex index = (TypeIndex) leaderDb.getSchema().getIndexByName(TYPE + "[n]");
        assertThat(index.scheduleCompaction()).isTrue();
        assertThat(index.compact()).isTrue();
      }
      }
      waitForReplicationIsCompleted(follower);

      assertThat(((TypeIndex) followerDb.getSchema().getIndexByName(type + "[n]")).isHiddenFromTransaction()).isFalse();
      assertThat(((DatabaseInternal) followerDb).getTransactionManager().getIndexesRegisteredSince(-1)).allSatisfy(
          (name, sequence) -> assertThat(followerDb.getSchema().existsIndex(name)).isTrue());
      assertThat(plan(followerDb, type)).contains("FETCH FROM INDEX");
      if (change.equals("otherType")) {
        assertReadsItsWrites(followerDb);
        // refused for the schema change as always, whatever the change is about
        assertRetryable(catchThrowable(followerDb::commit));
      }
    } finally {
      rollbackIfOpen();
    }
  }

  private void createRecords() throws Exception {
    leader = requireLeaderIndex();
    follower = firstFollowerOf(leader);
    leaderDb = getServerDatabase(leader, getDatabaseName());
    followerDb = getServerDatabase(follower, getDatabaseName());

    leaderDb.command("sql", "CREATE VERTEX TYPE " + TYPE + " BUCKETS 1").close();
    leaderDb.command("sql", "CREATE PROPERTY " + TYPE + ".id INTEGER").close();
    leaderDb.command("sql", "CREATE PROPERTY " + TYPE + ".n INTEGER").close();
    leaderDb.transaction(() -> {
      leaderDb.command("sql", "INSERT INTO " + TYPE + " SET id = 1, n = 1").close();
      leaderDb.command("sql", "INSERT INTO " + TYPE + " SET id = 3, n = 3").close();
    });
    waitForReplicationIsCompleted(follower);

    // Without the capability of every peer a transaction does not state where it was prepared, and is not refused for a schema change
    final RaftHAServer raft = getRaftPlugin(follower).getRaftHAServer();
    await().atMost(60, TimeUnit.SECONDS).pollInterval(100, TimeUnit.MILLISECONDS).until(() -> {
      raft.peersMissingCapabilityNow(PeerCapabilities.TX_PREPARED_AT_INDEX);
      return raft.allPeersSupport(PeerCapabilities.TX_PREPARED_AT_INDEX);
    });
  }

  private void writeThroughTheJavaApi() {
    RID third = null;
    for (final var records = followerDb.iterateType(TYPE, false); records.hasNext(); ) {
      final Document record = records.next().asDocument();
      if (record.getInteger("id") == 3)
        third = record.getIdentity();
    }
    followerDb.newVertex(TYPE).set("id", 2).set("n", 5).save();
    followerDb.lookupByRID(third, true).asDocument().modify().set("n", 6).save();
  }

  private void createIndex(final String indexType) {
    createIndex("n", indexType);
  }

  /** {@code n} is a property the records have, {@code m} one that is declared with the index. */
  private void createIndex(final String property, final String indexType) {
    if (property.equals("m"))
      leaderDb.command("sql", "CREATE PROPERTY " + TYPE + ".m INTEGER").close();
    leaderDb.command("sql", "CREATE INDEX ON " + TYPE + " (" + property + ") " + indexType + " NULL_STRATEGY SKIP").close();
    waitForReplicationIsCompleted(follower);
    assertThat(followerDb.getSchema().existsIndex(TYPE + "[" + property + "]")).as("the follower has the index").isTrue();
  }

  private Document load(final int id) {
    for (final var records = followerDb.iterateType(TYPE, false); records.hasNext(); ) {
      final Document record = records.next().asDocument();
      if (record.getInteger("id") == id)
        return record;
    }
    throw new IllegalStateException("No record " + id);
  }

  /** The record is found through the index and by a scan, which the second condition makes of it. */
  private void assertEveryServerFinds(final String property, final int value, final int id, final int entries) {
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).untilAsserted(() -> {
        final Database db = getServerDatabase(server, getDatabaseName());
        assertThat(ids(db, "(" + property + " = " + value + ") OR id < -1")).as("record of server %d", server).containsExactly(id);
        assertThat(plan(db, TYPE, property)).contains("FETCH FROM INDEX");
        assertThat(ids(db, property + " = " + value)).as("index of server %d", server).containsExactly(id);
        assertThat(db.getSchema().getIndexByName(TYPE + "[" + property + "]").countEntries()).as("entries of server %d", server)
            .isEqualTo(entries);
      });
    }
  }

  private static void assertReadsItsWrites(final Database db) {
    assertThat(ids(db, "n = 5")).containsExactly(2);
    assertThat(ids(db, "n = 6")).containsExactly(3);
    assertThat(ids(db, "n = 3")).isEmpty();
    assertThat(ids(db, "n > 0")).containsExactlyInAnyOrder(1, 2, 3);
    try (final ResultSet rs = db.query("opencypher", "MATCH (t:" + TYPE + ") WHERE t.n = 5 RETURN t.id AS id")) {
      assertThat(rs.next().<Number>getProperty("id").intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** Through the index and as a scan, which the second condition makes of it. */
  private void assertEveryServerHoldsTheWrites() {
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).untilAsserted(() -> {
        final Database db = getServerDatabase(server, getDatabaseName());
        assertThat(ids(db, "(n > 0) OR id < -1")).as("records of server %d", server).containsExactlyInAnyOrder(1, 2, 3);
        assertReadsItsWrites(db);
        assertThat(db.getSchema().getIndexByName(TYPE + "[n]").countEntries()).as("entries of server %d", server).isEqualTo(3);
      });
    }
  }

  private static void assertRetryable(final Throwable refusal) {
    assertThat(CauseChain.find(refusal, ConcurrentModificationException.class)).as("got %s", refusal).isNotNull();
  }

  private void rollbackIfOpen() {
    if (followerDb.isTransactionActive())
      followerDb.rollback();
  }

  private static List<Integer> ids(final Database db, final String where) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = db.query("sql", "SELECT id FROM " + TYPE + " WHERE " + where)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private static String plan(final Database db) {
    return plan(db, TYPE);
  }

  private static String plan(final Database db, final String type) {
    return plan(db, type, "n");
  }

  private static String plan(final Database db, final String type, final String property) {
    try (final ResultSet rs = db.query("sql", "EXPLAIN SELECT id FROM " + type + " WHERE " + property + " = 5")) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private JSONArray query(final String session, final String verb, final String sql) throws Exception {
    final HttpResponse<String> response = post(verb, new JSONObject().put("language", "sql").put("command", sql).toString(), session);
    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return new JSONObject(response.body()).getJSONArray("result");
  }

  private static List<Integer> idsOf(final JSONArray rows) {
    final List<Integer> ids = new ArrayList<>();
    for (int i = 0; i < rows.length(); i++)
      ids.add(rows.getJSONObject(i).getInt("id"));
    return ids;
  }

  private HttpResponse<String> post(final String verb, final String body, final String session) throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder(
            URI.create(getServerHttpUrl(follower, "/api/v1/" + verb + "/" + getDatabaseName())))
        .header("Authorization", basicAuthorization("root", BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS))
        .POST(HttpRequest.BodyPublishers.ofString(body));
    if (session != null)
      request.header(HttpSessionManager.ARCADEDB_SESSION_ID, session);
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
  }
}
