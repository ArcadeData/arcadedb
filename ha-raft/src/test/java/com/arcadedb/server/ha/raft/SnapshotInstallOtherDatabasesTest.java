/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A snapshot install, and the repair of an interrupted one, take the registry lock and the node-wide 503 window
 * ({@link ArcadeDBServer#setSnapshotInstallInProgress}) only once the database they replace is closed: until then the
 * node serves, opens and creates its other databases. Both are held while the files move. One test per path of
 * {@link SnapshotInstaller} that moves files under a registered database.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SnapshotInstallOtherDatabasesTest {
  private static final String REPLACED_DB   = "replaced";
  private static final String OTHER_DB      = "other";
  private static final String CREATED_DB    = "created";
  private static final String ORIGINAL_TYPE = "OriginalContent";
  private static final String SNAPSHOT_TYPE = "SnapshotContent";
  private static final String PASSWORD      = "DefaultPasswordForTests";

  @TempDir
  private Path root;

  private final CountDownLatch  releaseReader        = new CountDownLatch(1);
  private final AtomicBoolean   windowOpenDuringSwap = new AtomicBoolean();
  private final AtomicBoolean   lockHeldDuringSwap   = new AtomicBoolean();
  private final ExecutorService threads              = Executors.newCachedThreadPool();
  private       Path            databasesDir;
  private       Path            replacedDir;
  private       ArcadeDBServer  server;

  @FunctionalInterface
  private interface Replacement {
    void run() throws Exception;
  }

  @BeforeEach
  void startServer() throws IOException {
    databasesDir = root.resolve("databases");
    Files.createDirectories(databasesDir);
    replacedDir = databasesDir.resolve(REPLACED_DB);

    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_NAME, "ArcadeDB_other_databases");
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, databasesDir.toString());
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, root.toString());
    config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, PASSWORD);
    config.setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_HOST, "localhost");
    config.setValue(GlobalConfiguration.HA_ENABLED, false);
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INSTALL_RETRIES, 0);
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INSTALL_RETRY_BASE_MS, 1);
    server = new ArcadeDBServer(config);
    server.start();

    server.createDatabase(OTHER_DB, ComponentFile.MODE.READ_WRITE);
    server.createDatabase(REPLACED_DB, ComponentFile.MODE.READ_WRITE).getSchema().createDocumentType(ORIGINAL_TYPE);

    final Runnable barrier = () -> {
      windowOpenDuringSwap.set(server.isSnapshotInstallInProgress());
      lockHeldDuringSwap.set(Thread.holdsLock(server.getDatabasesLock()));
    };
    SnapshotInstaller.swapBarrierForTesting = barrier;
    SnapshotInstaller.recoveryBarrierForTesting = barrier;
  }

  @AfterEach
  void stopServer() throws InterruptedException {
    SnapshotInstaller.swapBarrierForTesting = null;
    SnapshotInstaller.recoveryBarrierForTesting = null;
    releaseReader.countDown();
    threads.shutdown();
    threads.awaitTermination(60, TimeUnit.SECONDS);
    if (server != null) {
      for (final String name : List.of(REPLACED_DB, OTHER_DB, CREATED_DB))
        if (server.existsDatabase(name))
          server.getDatabaseForOperator(name).getEmbedded().drop();
      server.stop();
    }
  }

  @Test
  @Timeout(180)
  void theOtherDatabasesAreServedUntilAnInstallMovesFiles() throws Exception {
    stageSnapshot();

    replaceWhileTheDatabaseIsRead(() -> SnapshotInstaller.swapAndReopen(REPLACED_DB, replacedDir,
        replacedDir.resolve(SnapshotInstaller.SNAPSHOT_NEW_DIR), replacedDir.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR),
        replacedDir.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE), server));
  }

  @Test
  @Timeout(180)
  void theOtherDatabasesAreServedUntilAnInstallReconcilesThePreviousOne() throws Exception {
    stageSnapshot();
    Files.createDirectories(replacedDir.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR));
    Files.writeString(replacedDir.resolve(SnapshotInstaller.SNAPSHOT_SWAP_STATE_FILE), "BACKING_UP");

    // The install completes the interrupted swap, then ends at its own download: no leader address resolves
    replaceWhileTheDatabaseIsRead(() -> assertThatThrownBy(
        () -> SnapshotInstaller.install(REPLACED_DB, replacedDir.toString(), () -> null, () -> null, null, server)).isInstanceOf(
        IOException.class));
  }

  @Test
  @Timeout(180)
  void theOtherDatabasesAreServedUntilTheRecoveryPassMovesFiles() throws Exception {
    stageSnapshot();
    Files.createDirectories(replacedDir.resolve(SnapshotInstaller.SNAPSHOT_BACKUP_DIR));
    Files.writeString(replacedDir.resolve(SnapshotInstaller.SNAPSHOT_SWAP_STATE_FILE), "BACKING_UP");

    replaceWhileTheDatabaseIsRead(() -> SnapshotInstaller.recoverPendingSnapshotSwaps(databasesDir, server));
  }

  /** Runs {@code replacement} while a reader is inside the database, and checks the node before and after the reader leaves. */
  private void replaceWhileTheDatabaseIsRead(final Replacement replacement) throws Exception {
    final LocalDatabase replaced = (LocalDatabase) server.getDatabaseForOperator(REPLACED_DB).getEmbedded();

    final CountDownLatch reading = new CountDownLatch(1);
    threads.submit(() -> replaced.executeInReadLock(() -> {
      reading.countDown();
      releaseReader.await();
      return null;
    }));
    assertThat(reading.await(30, TimeUnit.SECONDS)).isTrue();

    final Future<?> replacing = threads.submit(() -> {
      replacement.run();
      return null;
    });
    while (!replaced.isClosedForReopen()) {
      assertThat(replacing.isDone()).as("the replacement waits for the reader").isFalse();
      Thread.sleep(10);
    }

    assertThat(server.isSnapshotInstallInProgress()).as("the window is not open before the files move").isFalse();
    assertThat(get("/api/v1/ready")).isEqualTo(204);
    assertThat(query(OTHER_DB)).isEqualTo(200);
    final Future<ServerDatabase> created = threads.submit(
        () -> server.createDatabase(CREATED_DB, ComponentFile.MODE.READ_WRITE));
    assertThat(created.get(30, TimeUnit.SECONDS).isOpen()).as("the registry lock is free").isTrue();
    assertThat(query(CREATED_DB)).isEqualTo(200);
    assertThat(replacing.isDone()).as("the replacement still waits for the reader").isFalse();

    releaseReader.countDown();
    replacing.get(60, TimeUnit.SECONDS);

    assertThat(windowOpenDuringSwap).as("the window is open while the files move").isTrue();
    assertThat(lockHeldDuringSwap).as("the registry lock is held while the files move").isTrue();
    assertThat(server.isSnapshotInstallInProgress()).as("the window is closed at the end").isFalse();
    assertThat(server.existsDatabase(REPLACED_DB)).as("the database is registered again").isTrue();
    final ServerDatabase reopened = server.getDatabaseForOperator(REPLACED_DB);
    assertThat(reopened.getSchema().existsType(SNAPSHOT_TYPE)).isTrue();
    assertThat(reopened.getSchema().existsType(ORIGINAL_TYPE)).isFalse();
    assertThat(query(REPLACED_DB)).isEqualTo(200);
  }

  /** Stages a complete snapshot in the directory of the open database, with the marker every install leaves on disk. */
  private void stageSnapshot() throws IOException {
    final Path source = root.resolve("snapshot-source");
    try (final DatabaseFactory factory = new DatabaseFactory(source.toString()); final Database snapshot = factory.create()) {
      snapshot.getSchema().createDocumentType(SNAPSHOT_TYPE);
    }
    final Path snapshotNew = replacedDir.resolve(SnapshotInstaller.SNAPSHOT_NEW_DIR);
    Files.createDirectories(snapshotNew);
    try (final Stream<Path> files = Files.list(source)) {
      for (final Path file : files.filter(Files::isRegularFile).toList())
        Files.copy(file, snapshotNew.resolve(file.getFileName().toString()));
    }
    Files.writeString(snapshotNew.resolve(SnapshotInstaller.SNAPSHOT_COMPLETE_FILE), "");
    Files.writeString(replacedDir.resolve(SnapshotInstaller.SNAPSHOT_PENDING_FILE), "");
  }

  private int get(final String path) throws Exception {
    return send(request(path).GET());
  }

  private int query(final String databaseName) throws Exception {
    return send(request("/api/v1/query/" + databaseName).POST(HttpRequest.BodyPublishers.ofString(
        new JSONObject().put("language", "sql").put("command", "select from schema:types").toString())));
  }

  private HttpRequest.Builder request(final String path) {
    return HttpRequest.newBuilder(URI.create("http://localhost:" + server.getHttpServer().getPort() + path))
        .timeout(Duration.ofSeconds(30)).header("Authorization", "Basic " + Base64.getEncoder()
            .encodeToString(("root:" + PASSWORD).getBytes(StandardCharsets.UTF_8)));
  }

  private static int send(final HttpRequest.Builder request) throws Exception {
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
    }
  }
}
