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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15037. A type rename moved its bucket and index files and then published the result. Another schema change that ran on
 * the leader between the two - its session ships the WHOLE schema, which already named the type and its buckets by their new names -
 * reached the followers with no rename in it, so they loaded a schema naming bucket files they did not have yet and dropped the
 * buckets of the type for good (seen on an edge type around a kill -9 and a rolling restart of a three node cluster: "Cannot find
 * bucket 'D2_12_0' ... removing it from type configuration", the type left with "buckets":[] on two nodes while the leader kept it).
 * The files now move inside the session that publishes them, for every kind of type.
 * <p>
 * The other change is made to run exactly there, on the rename's own thread, from the leader check a schema session starts with.
 * The test then reads every schema entry the leader shipped the way a follower would apply it: its renames and file creations first,
 * then the schema, which must not name a bucket the follower has no file for.
 */
class TypeRenamePublishesWithItsFilesTest {
  @TempDir
  Path tempDir;

  private LocalDatabase db;

  @AfterEach
  void tearDown() {
    if (db != null && db.isOpen())
      db.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = { "EDGE", "VERTEX", "DOCUMENT", "TIMESERIES" })
  void anotherSchemaChangeDuringARenameNeverShipsBucketNamesTheFollowersHaveNoFileFor(final String kind) {
    createTypes(kind);

    // What a follower holds: the leader's files under the names they had before the rename
    final Map<Integer, String> followerFiles = componentNames(db);

    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = leader(broker);
    final RaftReplicatedDatabase replicated = new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), db, raft);

    // A schema change of another thread of this node, placed where it can only matter: after the rename moved its files and
    // before the session that publishes them started
    final AtomicBoolean ran = new AtomicBoolean();
    raft.on("isLeader", args -> {
      if (!db.getFileManager().isRecordingChangesOnCurrentThread() && !componentNames(db).equals(followerFiles)
          && ran.compareAndSet(false, true))
        replicated.getSchema().getType("Other").createProperty("p", Type.STRING);
      return true;
    });

    replicated.getSchema().getType("T").rename("T2");

    assertThat(ran.get())
        .as("a leader check outside the recording session saw the moved files: the window between the file moves and the session "
            + "that publishes them is open")
        .isFalse();

    assertFollowerHasEveryBucketTheEntriesName(broker, followerFiles);
    assertRenamed(kind);
  }

  /**
   * A schema change another thread starts while the rename is in its session waits for it and ships after it: the rename holds the
   * database write lock from the first file move to the entry that publishes the moves.
   */
  @ParameterizedTest
  @ValueSource(strings = { "EDGE", "TIMESERIES" })
  @Timeout(120)
  void aSchemaChangeOfAnotherThreadStartedMidRenameShipsAfterIt(final String kind) throws Exception {
    createTypes(kind);
    final Map<Integer, String> followerFiles = componentNames(db);

    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = leader(broker);
    final RaftReplicatedDatabase replicated = new RaftReplicatedDatabase(TestServerHelper.unstartedServer(), db, raft);

    final AtomicReference<Thread> competing = new AtomicReference<>();
    final AtomicReference<Throwable> competingFailure = new AtomicReference<>();
    final AtomicBoolean competingDoneBeforeTheRenameShipped = new AtomicBoolean();
    broker.on("replicateSchema", args -> {
      @SuppressWarnings("unchecked")
      final Map<Integer, String> renames = (Map<Integer, String>) args[9];
      if (renames != null && !renames.isEmpty() && competing.get() == null) {
        // the rename's own entry, shipped from inside its session: a DDL of another thread starts now and must wait
        final Thread thread = new Thread(() -> {
          try {
            replicated.getSchema().getType("Other").createProperty("p", Type.STRING);
          } catch (final Throwable t) {
            competingFailure.set(t);
          }
        }, "competing-ddl-15037");
        competing.set(thread);
        thread.start();
        awaitParkedOrDone(thread);
        competingDoneBeforeTheRenameShipped.set(!thread.isAlive());
      }
      return null;
    });

    replicated.getSchema().getType("T").rename("T2");
    final Thread thread = competing.get();
    assertThat(thread).as("the competing schema change was started from inside the rename's session").isNotNull();
    thread.join(60_000);

    assertThat(thread.isAlive()).as("the competing schema change ended").isFalse();
    assertThat(competingFailure.get()).as("the competing schema change failed").isNull();
    assertThat(competingDoneBeforeTheRenameShipped.get()).as("the competing schema change completed inside the rename's session")
        .isFalse();
    assertThat(broker.calls("replicateSchema")).as("the rename's entry, then the competing one").hasSizeGreaterThanOrEqualTo(2);
    assertThat(db.getSchema().getType("Other").existsProperty("p")).isTrue();

    assertFollowerHasEveryBucketTheEntriesName(broker, followerFiles);
    assertRenamed(kind);
  }

  private void createTypes(final String kind) {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("leader").toString()).create();
    if ("TIMESERIES".equals(kind)) {
      db.command("sql", "CREATE TIMESERIES TYPE T TIMESTAMP ts PRECISION MILLISECOND TAGS (host STRING) FIELDS (v DOUBLE) SHARDS 2");
      db.command("sql", "INSERT INTO T SET ts = 1000, host = 'h1', v = 1.5");
    } else
      db.command("sql", "CREATE " + kind + " TYPE T BUCKETS 2");
    db.command("sql", "CREATE DOCUMENT TYPE Other");
  }

  private FakeRaftHAServer leader(final FakeRaftTransactionBroker broker) {
    final ArcadeStateMachine stateMachine = new ArcadeStateMachine() {
      @Override
      DatabaseInternal databaseFor(final String databaseName) {
        return db;
      }

      @Override
      ClientId localClientId() {
        return null;
      }

      @Override
      long currentRaftTerm() {
        return 7L;
      }
    };
    final FakeRaftHAServer raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(7L)
        .transactionBroker(broker);
    stateMachine.setRaftHAServer(raft);
    return raft;
  }

  private void assertRenamed(final String kind) {
    if ("TIMESERIES".equals(kind)) {
      assertThat(componentNames(db).values()).as("the files of the engine").contains("T2_shard_0", "T2_shard_1")
          .doesNotContain("T_shard_0", "T_shard_1");
      assertThat(db.query("sql", "SELECT count(*) AS c FROM T2").next().<Number>getProperty("c").longValue()).isEqualTo(1L);
    } else
      assertThat(db.getSchema().getType("T2").getBuckets(false)).hasSize(2);
  }

  /** Applies every schema entry the leader shipped, in order, the way a follower does, and checks the buckets each one names. */
  private static void assertFollowerHasEveryBucketTheEntriesName(final FakeRaftTransactionBroker broker,
      final Map<Integer, String> followerFiles) {
    final List<List<Object>> entries = broker.calls("replicateSchema");
    assertThat(entries).isNotEmpty();
    for (final List<Object> entry : entries) {
      apply(followerFiles, entry);
      final String schemaJson = (String) entry.get(1);
      if (schemaJson == null || schemaJson.isEmpty())
        // a delta against an earlier entry: nothing to read the buckets off
        continue;
      final Set<String> missing = new HashSet<>();
      final JSONObject types = new JSONObject(schemaJson).getJSONObject("types");
      for (final String typeName : types.keySet())
        for (final Object bucket : types.getJSONObject(typeName).getJSONArray("buckets", new JSONArray()).toList())
          if (!followerFiles.containsValue((String) bucket))
            missing.add(typeName + ":" + bucket);
      assertThat(missing).as("buckets the schema entry names that a follower has no file for").isEmpty();
    }
  }

  @SuppressWarnings("unchecked")
  private static void apply(final Map<Integer, String> files, final List<Object> entry) {
    files.putAll((Map<Integer, String>) entry.get(2));
    for (final Integer removed : ((Map<Integer, String>) entry.get(3)).keySet())
      files.remove(removed);
    final Map<Integer, String> renames = (Map<Integer, String>) entry.get(9);
    if (renames != null)
      files.putAll(renames);
  }

  private static Map<Integer, String> componentNames(final DatabaseInternal database) {
    final Map<Integer, String> names = new HashMap<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null && file.getComponentName() != null)
        names.put(file.getFileId(), file.getComponentName());
    return names;
  }

  /** Waits until {@code thread} is parked (on a lock or a wait) or has ended; a hang detector bound, not a latency one. */
  private static void awaitParkedOrDone(final Thread thread) {
    final long deadline = System.nanoTime() + 10_000_000_000L;
    while (thread.isAlive() && System.nanoTime() < deadline) {
      final Thread.State state = thread.getState();
      if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING || state == Thread.State.BLOCKED)
        return;
      Thread.onSpinWait();
    }
  }
}
