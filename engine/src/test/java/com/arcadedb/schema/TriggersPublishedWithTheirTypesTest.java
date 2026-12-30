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
package com.arcadedb.schema;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.Record;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.schema.trigger.JavaTrigger;
import com.arcadedb.utility.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A schema load, which is how a follower gets the changes of its leader, publishes new type instances while saves keep running. The
 * triggers and the INCREMENTAL materialized views of the schema listen on those instances, so a save that finds a type the load has
 * published must find its listeners on it, whatever the change was about (issue #16347).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class TriggersPublishedWithTheirTypesTest {
  private static final String LEADER_PATH  = "target/databases/TriggersPublishedWithTheirTypes-leader";
  private static final String REPLICA_PATH = "target/databases/TriggersPublishedWithTheirTypes-replica";

  private final ExecutorService  applyThread = Executors.newSingleThreadExecutor();
  private final ExecutorService  writers     = Executors.newFixedThreadPool(4);
  private       DatabaseInternal leader;
  private       DatabaseInternal replica;

  /**
   * Marks every record it is fired for, and counts them. Building it is the one step of a schema load a test can hold: armed, the
   * constructor waits, which stops the load where it brings the listener of this trigger up.
   */
  public static final class GateTrigger implements JavaTrigger {
    static final    AtomicInteger  FIRED = new AtomicInteger();
    static volatile CountDownLatch reached;
    static volatile CountDownLatch release;

    public GateTrigger() throws InterruptedException {
      final CountDownLatch gate = release;
      if (gate != null) {
        reached.countDown();
        if (!gate.await(2, TimeUnit.MINUTES))
          throw new IllegalStateException("The test never released the schema load");
      }
    }

    static void arm() {
      reached = new CountDownLatch(1);
      release = new CountDownLatch(1);
    }

    static void disarm() {
      final CountDownLatch gate = release;
      release = null;
      if (gate != null)
        gate.countDown();
    }

    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      FIRED.incrementAndGet();
      ((MutableDocument) record).set("stamped", true);
      return true;
    }
  }

  @BeforeEach
  void createLeader() {
    GateTrigger.disarm();
    GateTrigger.FIRED.set(0);
    FileUtils.deleteRecursively(new File(LEADER_PATH));
    FileUtils.deleteRecursively(new File(REPLICA_PATH));
    leader = (DatabaseInternal) new DatabaseFactory(LEADER_PATH).create();
    onLeader("CREATE DOCUMENT TYPE Log", "CREATE DOCUMENT TYPE T", "CREATE PROPERTY T.id INTEGER", "CREATE PROPERTY T.n INTEGER",
        "CREATE TRIGGER gate BEFORE CREATE ON TYPE T EXECUTE JAVA '" + GateTrigger.class.getName() + "'");
  }

  @AfterEach
  void dropBoth() throws Exception {
    GateTrigger.disarm();
    writers.shutdown();
    applyThread.shutdown();
    assertThat(writers.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
    assertThat(applyThread.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
    if (replica != null)
      replica.drop();
    leader.drop();
  }

  /**
   * The load is held where it builds the listener of the only trigger of the database, and a record is saved meanwhile. Whichever
   * generation of the type the save finds, the trigger is on it, and the schema never says it has no trigger at all, which is what
   * lets a save skip looking for them.
   */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aSaveWhileALoadBringsItsTriggerUpFiresIt(final boolean fullLoad) throws Exception {
    onLeader("CREATE MATERIALIZED VIEW TView AS SELECT id FROM T REFRESH INCREMENTAL");
    startReplica();
    final LocalSchema schema = replica.getSchema().getEmbedded();
    assertThat(schema.hasTriggerListeners()).isTrue();

    // nothing to do with the trigger, nor with the view
    onLeader("ALTER PROPERTY T.n MAX 100");
    GateTrigger.arm();
    final Future<?> load = applyThread.submit(() -> {
      applySchemaChange(fullLoad);
      return null;
    });
    assertThat(GateTrigger.reached.await(1, TimeUnit.MINUTES)).as("the load builds the listener of the trigger").isTrue();

    assertThat(schema.hasTriggerListeners()).as("a trigger exists before the load and after it").isTrue();
    final CountDownLatch saved = new CountDownLatch(1);
    final AtomicInteger firedBySave = new AtomicInteger(-1);
    final AtomicBoolean stamped = new AtomicBoolean();
    final Future<?> save = writers.submit(() -> {
      replica.begin();
      final int before = GateTrigger.FIRED.get();
      final MutableDocument created = replica.newDocument("T").set("id", 2).save();
      firedBySave.set(GateTrigger.FIRED.get() - before);
      stamped.set(created.has("stamped"));
      saved.countDown();
      replica.commit();
      return null;
    });
    assertThat(saved.await(1, TimeUnit.MINUTES)).as("a save does not wait for the load").isTrue();
    assertThat(firedBySave.get()).as("the trigger fired for the record saved during the load").isEqualTo(1);
    assertThat(stamped.get()).isTrue();
    assertThat(schema.hasTriggerListeners()).isTrue();

    GateTrigger.disarm();
    load.get(2, TimeUnit.MINUTES);
    save.get(2, TimeUnit.MINUTES);
    assertThat(schema.hasTriggerListeners()).isTrue();
    assertThat(replica.getSchema().getType("T").getProperty("n").getMax()).isEqualTo("100");

    // once, not by the listener of each generation
    final int before = GateTrigger.FIRED.get();
    replica.transaction(() -> replica.newDocument("T").set("id", 3).save());
    assertThat(GateTrigger.FIRED.get() - before).isEqualTo(1);

    assertThat(unstamped()).isEmpty();
    // id 1 was there when the view was created. A pass of the view can still be running after the commit that asked for it
    Awaitility.await().atMost(1, TimeUnit.MINUTES).pollInterval(50, TimeUnit.MILLISECONDS)
        .untilAsserted(() -> assertThat(viewIds()).containsExactlyInAnyOrder(1, 2, 3));
  }

  /**
   * Saves racing a series of loads, with nothing held: every record went through the BEFORE trigger, which marks it, through the
   * AFTER trigger, which writes one audit record in the same transaction, and reached the INCREMENTAL view.
   */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void everySaveRacingALoadFiresItsTriggers(final boolean fullLoad) throws Exception {
    onLeader("CREATE TRIGGER audit AFTER CREATE ON TYPE T EXECUTE SQL 'INSERT INTO Log SET what = 1'",
        "CREATE MATERIALIZED VIEW TView AS SELECT id FROM T REFRESH INCREMENTAL");
    startReplica();

    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicInteger nextId = new AtomicInteger(100);
    final AtomicInteger created = new AtomicInteger();
    final List<Future<?>> running = new ArrayList<>();
    for (int w = 0; w < 4; w++)
      running.add(writers.submit(() -> {
        while (!stop.get()) {
          final int id = nextId.getAndIncrement();
          replica.transaction(() -> replica.newDocument("T").set("id", id).save(), false, 50);
          created.incrementAndGet();
        }
        return null;
      }));

    try {
      applyThread.submit(() -> {
        for (int i = 0; i < 12; i++) {
          onLeader("ALTER PROPERTY T.n MAX " + (100 + i));
          applySchemaChange(fullLoad);
        }
        return null;
      }).get(5, TimeUnit.MINUTES);
    } finally {
      stop.set(true);
    }
    for (final Future<?> writer : running)
      writer.get(2, TimeUnit.MINUTES);

    assertThat(created.get()).isPositive();
    assertThat(unstamped()).as("records the BEFORE CREATE trigger did not mark").isEmpty();
    assertThat(count("Log")).as("audit records of the AFTER CREATE trigger").isEqualTo(created.get());
    // and the record the replica started with. A pass of the view can still be running after the commit that asked for it
    Awaitility.await().atMost(1, TimeUnit.MINUTES).pollInterval(50, TimeUnit.MILLISECONDS)
        .untilAsserted(() -> assertThat(viewIds()).hasSize(created.get() + 1));
  }

  private List<Integer> unstamped() {
    final List<Integer> ids = new ArrayList<>();
    for (final var records = replica.iterateType("T", true); records.hasNext(); ) {
      final var document = records.next().asDocument();
      // the one the leader created before the replica existed went through its trigger too
      if (!document.has("stamped"))
        ids.add(document.getInteger("id"));
    }
    return ids;
  }

  private List<Integer> viewIds() {
    final List<Integer> ids = new ArrayList<>();
    for (final var records = replica.iterateType("TView", true); records.hasNext(); )
      ids.add(records.next().asDocument().getInteger("id"));
    return ids;
  }

  private long count(final String type) {
    long count = 0;
    for (final var records = replica.iterateType(type, true); records.hasNext(); records.next())
      ++count;
    return count;
  }

  private void startReplica() {
    leader.transaction(() -> onLeader("INSERT INTO T SET id = 1, n = 5"));
    leader.transaction(() -> onLeader("DELETE FROM Log"));
    leader.close();
    FileUtils.deleteRecursively(new File(REPLICA_PATH));
    try {
      FileUtils.copyDirectory(new File(LEADER_PATH), new File(REPLICA_PATH));
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
    leader = (DatabaseInternal) new DatabaseFactory(LEADER_PATH).open();
    replica = (DatabaseInternal) new DatabaseFactory(REPLICA_PATH).open();
  }

  private void onLeader(final String... statements) {
    for (final String statement : statements)
      leader.command("sql", statement).close();
  }

  /** What a follower does with a schema entry: the files with their pages, the schema document, then the load. */
  private void applySchemaChange(final boolean fullLoad) throws IOException {
    leader.getPageManager().waitAllPagesOfDatabaseAreFlushed(leader);

    boolean renamed = false;
    final Set<Integer> held = fileIds(replica);
    for (final ComponentFile file : leader.getFileManager().getFiles())
      if (file != null) {
        final String name = new File(file.getFilePath()).getName();
        if (!held.contains(file.getFileId())) {
          final Path target = Path.of(REPLICA_PATH, name);
          Files.copy(Path.of(file.getFilePath()), target, StandardCopyOption.REPLACE_EXISTING);
          replica.getFileManager().getOrCreateFile(file.getFileId(), replica.getDatabasePath() + File.separator + target.getFileName());
        } else if (!replica.getFileManager().getFile(file.getFileId()).getComponentName().equals(file.getComponentName())) {
          ((PaginatedComponent) replica.getSchema().getEmbedded().getFileById(file.getFileId())).rename(file.getComponentName());
          renamed = true;
        }
      }

    final Set<Integer> retired = new HashSet<>(held);
    retired.removeAll(fileIds(leader));

    final LocalSchema schema = replica.getSchema().getEmbedded();
    schema.update(leader.getSchema().getEmbedded().toJSON());
    if (fullLoad || renamed || !schema.loadIncremental(ComponentFile.MODE.READ_WRITE, retired, Set.of()))
      schema.load(ComponentFile.MODE.READ_WRITE, true, false, retired);

    for (final Integer fileId : retired) {
      replica.getPageManager().deleteFile(replica, fileId);
      replica.getFileManager().dropFile(fileId);
      schema.removeFile(fileId);
    }
  }

  private static Set<Integer> fileIds(final DatabaseInternal database) {
    final Set<Integer> ids = new HashSet<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null)
        ids.add(file.getFileId());
    return ids;
  }
}
