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
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A type rename moves its bucket and index files and then publishes the result. Another schema change that runs on the
 * leader between the two - its session ships the WHOLE schema, which already names the type and its buckets by their new
 * names - reaches the followers with no rename in it, so they load a schema naming bucket files they do not have yet and
 * drop the buckets of the type for good (seen on an edge type around a kill -9 and a rolling restart of a three node
 * cluster: "Cannot find bucket 'D2_12_0' ... removing it from type configuration", the type left with "buckets":[] on two
 * nodes while the leader kept it).
 * <p>
 * The other change is made to run exactly there, on the rename's own thread, from the leader check the schema session
 * starts with. The test then reads every schema entry the leader shipped the way a follower would apply it: its renames
 * and file creations first, then the schema, which must not name a bucket the follower has no file for.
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
  @ValueSource(strings = { "EDGE", "VERTEX", "DOCUMENT" })
  void anotherSchemaChangeDuringARenameNeverShipsBucketNamesTheFollowersHaveNoFileFor(final String kind) {
    db = (LocalDatabase) new DatabaseFactory(tempDir.resolve("leader").toString()).create();
    db.command("sql", "CREATE " + kind + " TYPE T BUCKETS 2");
    db.command("sql", "CREATE DOCUMENT TYPE Other");

    // What a follower holds: the leader's files under the names they had before the rename
    final Map<Integer, String> followerFiles = componentNames(db);

    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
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
        .as("a leader check outside the recording session saw the moved files: the window between the file moves and the session that publishes them is open")
        .isFalse();

    final List<List<Object>> entries = broker.calls("replicateSchema");
    assertThat(entries).isNotEmpty();
    for (final List<Object> entry : entries) {
      final String schemaJson = (String) entry.get(1);
      if (schemaJson == null || schemaJson.isEmpty())
        // a delta against an earlier entry: nothing to read the buckets off
        continue;
      apply(followerFiles, entry);
      final Set<String> missing = new HashSet<>();
      final JSONObject types = new JSONObject(schemaJson).getJSONObject("types");
      for (final String typeName : types.keySet())
        for (final Object bucket : types.getJSONObject(typeName).getJSONArray("buckets").toList())
          if (!followerFiles.containsValue((String) bucket))
            missing.add(typeName + ":" + bucket);
      assertThat(missing).as("buckets the schema entry names that a follower has no file for").isEmpty();
    }
    assertThat(db.getSchema().getType("T2").getBuckets(false)).hasSize(2);
  }

  @SuppressWarnings("unchecked")
  private static void apply(final Map<Integer, String> files, final List<Object> entry) {
    files.putAll((Map<Integer, String>) entry.get(2));
    for (final Integer removed : ((Map<Integer, String>) entry.get(3)).keySet())
      files.remove(removed);
    files.putAll((Map<Integer, String>) entry.get(9));
  }

  private static Map<Integer, String> componentNames(final DatabaseInternal database) {
    final Map<Integer, String> names = new HashMap<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null && file.getComponentName() != null)
        names.put(file.getFileId(), file.getComponentName());
    return names;
  }
}
