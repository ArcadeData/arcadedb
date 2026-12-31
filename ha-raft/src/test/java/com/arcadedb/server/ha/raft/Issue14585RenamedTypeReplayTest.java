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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14585: a copy with no creation boundary on record (a database that existed before the cluster, a restore, data from
 * before #11919, a lost {@code .raft/created-index}) quarantined itself at every restart that followed a type rename, because
 * the replay brings back the entry that created the type and the file id it names is held under the new name. The copy now
 * records the names each file carried before, in its own schema, and the replayed entry is recognised.
 * <p>
 * No copy here has a creation boundary: nothing replicates the create of the database.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue14585RenamedTypeReplayTest {

  private static final long FIRST_INDEX = 100L;

  @TempDir
  Path tempDir;

  private final List<LocalDatabase> opened = new ArrayList<>();

  private Path                      leaderPath;
  private Path                      followerPath;
  private LocalDatabase             leaderDb;
  private LocalDatabase             followerDb;
  private FakeRaftTransactionBroker broker;
  private FakeRaftHAServer          raft;
  private ArcadeDBServer            followerServer;

  @BeforeEach
  void setUp() throws IOException {
    // The follower is a byte copy of the leader, the way a replica holds the same files under the same ids and names
    leaderPath = tempDir.resolve("leader").resolve("db");
    followerPath = tempDir.resolve("follower").resolve("db");
    new DatabaseFactory(leaderPath.toString()).create().close();
    copyDirectory(leaderPath, followerPath);
    leaderDb = open(leaderPath);
    followerDb = open(followerPath);
    followerServer = TestServerHelper.unstartedServer(tempDir.resolve("followerServer"), new ContextConfiguration());
    broker = new FakeRaftTransactionBroker();
  }

  @AfterEach
  void tearDown() {
    for (final LocalDatabase database : opened)
      if (database.isOpen())
        database.drop();
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aFollowerReplaysTheLogThatRenamedATypeAfterARestart(final boolean delta) {
    final RaftReplicatedDatabase leader = leader(delta);
    leader.command("sql", "CREATE DOCUMENT TYPE R BUCKETS 2");
    leader.command("sql", "CREATE PROPERTY R.id INTEGER");
    leader.command("sql", "CREATE INDEX ON R (id) UNIQUE");
    leader.command("sql", "ALTER TYPE R NAME R2");

    final List<ByteString> log = shippedEntries();
    apply(followerDb, followerServer, log);
    followerDb = reopen(followerDb, followerPath);

    assertThatCode(() -> apply(followerDb, followerServer, log)).doesNotThrowAnyException();

    assertThat(followerDb.getSchema().existsType("R")).isFalse();
    assertThat(followerDb.getSchema().getType("R2").getBuckets(false)).hasSize(2);
    assertThat(followerDb.getSchema().getType("R2").getAllIndexes(false)).hasSize(1);
    assertThat(componentNames(followerDb)).isEqualTo(componentNames(leaderDb));
  }

  /** The node that renamed applied nothing from the log in that run (it originated the entries) and replays it all after. */
  @Test
  void theNodeThatRenamedReplaysItsOwnLogAfterARestart() {
    final RaftReplicatedDatabase leader = leader(false);
    leader.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
    leader.command("sql", "CREATE PROPERTY V.id INTEGER");
    leader.command("sql", "CREATE INDEX ON V (id) UNIQUE");
    leader.command("sql", "ALTER TYPE V NAME V2");
    leader.command("sql", "ALTER TYPE V2 NAME V3");

    final List<ByteString> log = shippedEntries();
    leaderDb = reopen(leaderDb, leaderPath);
    final Map<Integer, String> names = componentNames(leaderDb);

    assertThatCode(() -> replayAsAlreadyApplied(leaderDb, log)).doesNotThrowAnyException();

    assertThat(leaderDb.getSchema().existsType("V3")).isTrue();
    assertThat(componentNames(leaderDb)).isEqualTo(names);
  }

  /** A snapshot resync installs the leader's files: the former names have to come with them. */
  @Test
  void aCopyInstalledFromTheLeaderKnowsTheNamesItsFilesCarried() throws IOException {
    final RaftReplicatedDatabase leader = leader(false);
    leader.command("sql", "CREATE DOCUMENT TYPE R BUCKETS 1");
    leader.command("sql", "ALTER TYPE R NAME R2");

    final List<ByteString> log = shippedEntries();
    leaderDb.close();
    final Path installedPath = tempDir.resolve("installed").resolve("db");
    copyDirectory(leaderPath, installedPath);
    final LocalDatabase installed = open(installedPath);

    assertThatCode(() -> replayAsAlreadyApplied(installed, log)).doesNotThrowAnyException();
    assertThat(installed.getSchema().existsType("R2")).isTrue();
  }

  /** The safeguard of #11946 stays: a name the file never carried is a file id reused by another history. */
  @Test
  void anEntryNamingAFileUnderANameItNeverCarriedIsStillRefused() {
    final RaftReplicatedDatabase leader = leader(false);
    leader.command("sql", "CREATE DOCUMENT TYPE R BUCKETS 1");
    leader.command("sql", "ALTER TYPE R NAME R2");

    final int fileId = leaderDb.getSchema().getType("R2").getBuckets(false).getFirst().getFileId();
    final String name = leaderDb.getFileManager().getFile(fileId).getFileName();
    final ByteString foreign = RaftLogEntryCodec.encodeSchemaEntry(leaderDb.getName(),
        leaderDb.getSchema().getEmbedded().toJSON().toString(), Map.of(fileId, "Other" + name.substring(name.indexOf('_'))),
        Collections.emptyMap(), Collections.emptyList(), Collections.emptyList());

    assertThatThrownBy(() -> replayAsAlreadyApplied(leaderDb, List.of(foreign))).isInstanceOf(SchemaException.class)
        .hasMessageContaining("diverged");
  }

  /** One recording session creates the files and renames them: no follower holds them under the first name. */
  @Test
  void aTypeCreatedAndRenamedByOneScriptReachesTheFollower() {
    final RaftReplicatedDatabase leader = leader(false);
    leader.command("sqlscript", "CREATE DOCUMENT TYPE A BUCKETS 2; ALTER TYPE A NAME B;");

    assertThatCode(() -> apply(followerDb, followerServer, shippedEntries())).doesNotThrowAnyException();

    assertThat(followerDb.getSchema().existsType("B")).isTrue();
    assertThat(followerDb.getSchema().getType("B").getBuckets(false)).hasSize(2);
    assertThat(componentNames(followerDb)).isEqualTo(componentNames(leaderDb));
  }

  /**
   * The same shape with the create already announced by an instalment (#6136) when the rename comes: the follower holds the
   * files under the first name, not registered in its schema yet.
   */
  @Test
  @SuppressWarnings("unchecked")
  void aTypeRenamedAfterAnInstalmentAnnouncedItsFilesReachesTheFollower() throws IOException {
    leaderDb.command("sql", "CREATE DOCUMENT TYPE Big BUCKETS 1");
    leaderDb.command("sql", "CREATE PROPERTY Big.p INTEGER");
    leaderDb.transaction(() -> {
      for (int i = 0; i < 10; i++)
        leaderDb.newDocument("Big").set("p", i).save();
    });
    leaderDb.close();
    followerDb.drop();
    copyDirectory(leaderPath, followerPath);
    leaderDb = open(leaderPath);
    followerDb = open(followerPath);

    broker = new FakeRaftTransactionBroker() {
      @Override
      public long walChunkBudget() {
        // Every buffered commit crosses it, so the index build ships an instalment
        return 1;
      }
    };
    final RaftReplicatedDatabase leader = leader(false);
    leader.getSchema().bulkChange(() -> {
      leader.command("sql", "CREATE DOCUMENT TYPE A BUCKETS 1");
      leader.command("sql", "CREATE INDEX ON Big (p) NOTUNIQUE");
      leader.command("sql", "ALTER TYPE A NAME B");
    });
    assertThat(broker.calls("replicateSchema")).as("one session").hasSize(1);

    final List<ByteString> log = new ArrayList<>();
    for (final List<Object> call : broker.calls("replicateSchemaInstalment"))
      log.add(RaftLogEntryCodec.encodeSchemaEntry((String) call.get(0), "", (Map<Integer, String>) call.get(1),
          Collections.emptyMap(), (List<byte[]>) call.get(2), (List<Map<Integer, Integer>>) call.get(3), Collections.emptyList(),
          true, Collections.emptyList(), null, Collections.emptyMap()));
    assertThat(log).as("the session shipped instalments").isNotEmpty();
    log.addAll(shippedEntries());
    assertThat((Map<Integer, String>) broker.calls("replicateSchema").getFirst().get(9)).as("a rename of an announced file")
        .containsValue("B_0");

    assertThatCode(() -> apply(followerDb, followerServer, log)).doesNotThrowAnyException();

    assertThat(followerDb.getSchema().existsType("B")).isTrue();
    assertThat(followerDb.getSchema().getType("B").getBuckets(false)).hasSize(1);
    assertThat(componentNames(followerDb)).isEqualTo(componentNames(leaderDb));
  }

  @Test
  void theFormerNamesOfDroppedFilesLeaveTheSchema() {
    final RaftReplicatedDatabase leader = leader(false);
    leader.command("sql", "CREATE DOCUMENT TYPE R BUCKETS 1");
    leader.command("sql", "ALTER TYPE R NAME R2");
    assertThat(leaderDb.getSchema().getEmbedded().toJSON().has("formerFileNames")).isTrue();

    leader.command("sql", "DROP TYPE R2");

    assertThat(leaderDb.getSchema().getEmbedded().toJSON().has("formerFileNames")).isFalse();
  }

  private RaftReplicatedDatabase leader(final boolean delta) {
    final ArcadeStateMachine stateMachine = new ArcadeStateMachine() {
      @Override
      DatabaseInternal databaseFor(final String databaseName) {
        return leaderDb;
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
    raft = FakeRaftHAServer.detached().stateMachine(stateMachine).leader(true).currentTerm(7L).transactionBroker(broker);
    stateMachine.setRaftHAServer(raft);
    final ArcadeDBServer server = TestServerHelper.unstartedServer();
    server.getConfiguration().setValue(GlobalConfiguration.HA_SCHEMA_DELTA, delta);
    return new RaftReplicatedDatabase(server, leaderDb, raft);
  }

  private List<ByteString> shippedEntries() {
    final List<ByteString> entries = new ArrayList<>();
    for (final List<Object> call : broker.calls("replicateSchema"))
      entries.add(encode(call));
    assertThat(entries).isNotEmpty();
    return entries;
  }

  @SuppressWarnings("unchecked")
  private static ByteString encode(final List<Object> call) {
    return RaftLogEntryCodec.encodeSchemaEntry((String) call.get(0), (String) call.get(1), (Map<Integer, String>) call.get(2),
        (Map<Integer, String>) call.get(3), (List<byte[]>) call.get(4), (List<Map<Integer, Integer>>) call.get(5),
        (List<RaftLogEntryCodec.TsSealedBlob>) call.get(6), false, (List<RaftLogEntryCodec.TsSealedChunk>) call.get(7),
        (SchemaDelta.Payload) call.get(8), (Map<Integer, String>) call.get(9));
  }

  /** Applies the log from its first entry with a new state machine, as the run after a restart does. */
  private static void apply(final LocalDatabase database, final ArcadeDBServer server, final List<ByteString> log) {
    final ArcadeStateMachine stateMachine = boundTo(database, server);
    for (int i = 0; i < log.size(); i++) {
      stateMachine.applySchemaEntry(RaftLogEntryCodec.decode(log.get(i)), FIRST_INDEX + i, false);
      stateMachine.writePersistedAppliedIndex(FIRST_INDEX + i, database.getName());
    }
  }

  /** The replay of a node whose previous run reached the end of the log. */
  private void replayAsAlreadyApplied(final LocalDatabase database, final List<ByteString> log) {
    final ArcadeDBServer server = TestServerHelper.unstartedServer(tempDir.resolve("replay"), new ContextConfiguration());
    boundTo(database, server).writePersistedAppliedIndex(FIRST_INDEX + log.size(), database.getName());
    apply(database, server, log);
  }

  private static ArcadeStateMachine boundTo(final LocalDatabase database, final ArcadeDBServer server) {
    final ArcadeStateMachine stateMachine = new ArcadeStateMachine() {
      @Override
      DatabaseInternal databaseFor(final String databaseName) {
        return database;
      }

      @Override
      ClientId localClientId() {
        return null;
      }
    };
    stateMachine.setServer(server);
    return stateMachine;
  }

  private LocalDatabase open(final Path path) {
    final LocalDatabase database = (LocalDatabase) new DatabaseFactory(path.toString()).open();
    opened.add(database);
    return database;
  }

  private LocalDatabase reopen(final LocalDatabase database, final Path path) {
    database.close();
    return open(path);
  }

  private static Map<Integer, String> componentNames(final DatabaseInternal database) {
    final Map<Integer, String> names = new HashMap<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null && file.getComponentName() != null)
        names.put(file.getFileId(), file.getComponentName());
    return names;
  }

  private static void copyDirectory(final Path from, final Path to) throws IOException {
    try (final Stream<Path> paths = Files.walk(from)) {
      for (final Path source : (Iterable<Path>) paths::iterator) {
        final Path target = to.resolve(from.relativize(source));
        if (Files.isDirectory(source))
          Files.createDirectories(target);
        else
          Files.copy(source, target);
      }
    }
  }
}
