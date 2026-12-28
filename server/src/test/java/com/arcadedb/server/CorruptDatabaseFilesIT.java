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
package com.arcadedb.server;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.backup.AutoBackupSchedulerPlugin;
import com.arcadedb.server.monitor.MicrometerQueryMetricsRecorder;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.LockException;
import io.micrometer.core.instrument.Metrics;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Issue #15058: a database whose configuration.json cannot be parsed cannot be opened. It must not keep the other databases
 * down at boot, and it must be possible to drop it, or to restore over it, through the control plane (the only other way out
 * was deleting its directory by hand).
 */
class CorruptDatabaseFilesIT {

  private static void write(final File file, final String content) {
    try {
      Files.write(file.toPath(), content.getBytes(StandardCharsets.UTF_8));
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The boot: a database that cannot be opened is reported and skipped, except one another process holds. */
  @Nested
  class AtBoot extends StaticBaseServerTest {
    private static final String ROOT = "./target/corrupt-database-files";

    private ArcadeDBServer server;

    @BeforeEach
    @Override
    public void beginTest() {
      super.beginTest();
      FileUtils.deleteRecursively(new File(ROOT));
      for (final String name : new String[] { "good", "bad" }) {
        try (final DatabaseFactory factory = new DatabaseFactory(ROOT + "/databases/" + name); final Database db = factory.create()) {
          db.getSchema().createVertexType("V");
        }
      }
    }

    @AfterEach
    @Override
    public void endTest() {
      // also after a start that failed: it leaves the server short of started, with what it had brought up still running
      if (server != null)
        server.stop();
      FileUtils.deleteRecursively(new File(ROOT));
      super.endTest();
    }

    private ArcadeDBServer newServer() {
      final ContextConfiguration config = new ContextConfiguration();
      config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, ROOT);
      config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, ROOT + "/databases");
      config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, DEFAULT_PASSWORD_FOR_TESTS);
      config.setValue(GlobalConfiguration.SERVER_HTTP_IO_THREADS, 2);
      config.setValue(GlobalConfiguration.SERVER_PLUGINS, "");
      server = new ArcadeDBServer(config);
      return server;
    }

    private void assertTheServerBootsAndTheUnreadableDatabaseCanBeDropped() {
      newServer().start();

      assertThat(server.isStarted()).as("one unreadable database does not stop the server").isTrue();
      assertThat(server.existsDatabase("bad")).as("the unreadable database is not registered").isFalse();
      assertThat(server.getDatabaseForOperator("good").getSchema().existsType("V")).isTrue();
      // still a database of the server, and a request for it is answered with the reason it cannot be opened
      assertThat(server.isDatabaseOfServer("bad")).isTrue();
      assertThatThrownBy(() -> server.getDatabaseForClient("bad")).matches(ArcadeDBServer::isUnreadableFilesFailure);
      assertThat(server.getEventLog().getCurrentEvents().toString())
          .contains("Database 'bad' was NOT opened: its files cannot be read (").contains("'drop database bad'");

      final ServerControlPlane controlPlane = new ServerControlPlane(server);
      controlPlane.dropDatabase("bad");

      assertThat(new File(ROOT + "/databases/bad")).doesNotExist();
      assertThat(server.isDatabaseOfServer("bad")).isFalse();
      assertThat(server.getAvailableDatabaseNames()).contains("good").doesNotContain("bad");
      assertThat(server.getDatabaseForOperator("good").getSchema().existsType("V")).isTrue();

      // the name is free again, and the hold of the drop is released
      controlPlane.createDatabase("bad");
      controlPlane.dropDatabase("bad");
      assertThat(new File(ROOT + "/databases/bad")).doesNotExist();
    }

    @Test
    void theServerBootsAndTheUnreadableDatabaseCanBeDropped() {
      write(new File(ROOT + "/databases/bad/" + LocalDatabase.CONFIGURATION_FILE_NAME), "");

      assertTheServerBootsAndTheUnreadableDatabaseCanBeDropped();
    }

    @Test
    void aTruncatedConfigurationIsIsolatedToo() {
      write(new File(ROOT + "/databases/bad/" + LocalDatabase.CONFIGURATION_FILE_NAME), "{\"configuration\":{\"arcadedb.dateF");

      assertTheServerBootsAndTheUnreadableDatabaseCanBeDropped();
    }

    /**
     * A default database is created when it is not registered, and the unreadable one is not: creating it over its own files
     * failed and aborted the start the boot scan had just kept alive. It is left as it is, neither opened nor recreated.
     */
    @Test
    void anUnreadableDefaultDatabaseDoesNotStopTheBootEither() {
      final File configurationFile = new File(ROOT + "/databases/bad/" + LocalDatabase.CONFIGURATION_FILE_NAME);
      write(configurationFile, "");

      newServer().getConfiguration().setValue(GlobalConfiguration.SERVER_DEFAULT_DATABASES, "bad[];fresh[]");
      server.start();

      assertThat(server.isStarted()).as("an unreadable default database does not stop the server").isTrue();
      assertThat(server.existsDatabase("bad")).as("the unreadable database is not registered").isFalse();
      assertThat(configurationFile).as("and not recreated over its files").isEmpty();
      assertThat(new File(ROOT + "/databases/bad/" + LocalSchema.SCHEMA_FILE_NAME)).exists();
      assertThat(server.getDatabaseForOperator("good").getSchema().existsType("V")).isTrue();
      assertThat(server.existsDatabase("fresh")).as("the entries after it are still created").isTrue();
    }

    /**
     * A schema.json that cannot be parsed, with a schema.prev.json that cannot either, does not fail the open at all: the schema
     * load reports it and goes on. So that database never stopped the boot, and it is dropped the ordinary way, opened.
     */
    @Test
    void aSchemaUnparseableInBothCopiesDoesNotStopTheBootEither() {
      write(new File(ROOT + "/databases/bad/" + LocalSchema.SCHEMA_FILE_NAME), "{\"schemaVersion\":");
      write(new File(ROOT + "/databases/bad/" + LocalSchema.SCHEMA_PREV_FILE_NAME), "{\"schemaVersion\":");

      newServer().start();

      assertThat(server.isStarted()).isTrue();
      assertThat(server.getDatabaseForOperator("good").getSchema().existsType("V")).isTrue();

      new ServerControlPlane(server).dropDatabase("bad");

      assertThat(new File(ROOT + "/databases/bad")).doesNotExist();
      assertThat(server.isDatabaseOfServer("bad")).isFalse();
    }

    /** Any other reason to fail the open is isolated too: here a database that needs recovery, on a read-only server. */
    @Test
    void aDatabaseThatFailsToOpenDoesNotStopTheBoot() throws Exception {
      final File marker = new File(ROOT + "/databases/bad/database.lck");
      write(marker, "");

      newServer().getConfiguration().setValue(GlobalConfiguration.SERVER_DEFAULT_DATABASE_MODE, "READ_ONLY");
      server.getConfiguration().setValue(GlobalConfiguration.SERVER_DEFAULT_DATABASES, "bad[]");
      server.start();

      assertThat(server.isStarted()).isTrue();
      assertThat(server.existsDatabase("bad")).as("not registered").isFalse();
      assertThat(server.isDatabaseOfServer("bad")).as("still a database of the server").isTrue();
      assertThat(server.getDatabaseForOperator("good").getSchema().existsType("V")).isTrue();
      // the reason is not hidden: the server event log names the database and the cause, and a request is answered with it
      assertThat(server.getEventLog().getCurrentEvents().toString())
          .contains("Database 'bad' was NOT opened: ").contains("'open database bad'").doesNotContain("%s");
      assertThatThrownBy(() -> server.getDatabaseForClient("bad")).hasStackTraceContaining("recovery");
      // and the drop does not delete the files of a database whose files are readable
      assertThatThrownBy(() -> new ServerControlPlane(server).dropDatabase("bad")).hasStackTraceContaining("recovery");
      assertThat(marker).exists();
      assertThat(new File(ROOT + "/databases/bad/" + LocalSchema.SCHEMA_FILE_NAME)).exists();
    }

    /**
     * The one exception: a database another process holds is not "unreadable", and skipping it would start a
     * server that silently does not serve it. The start fails as it did before.
     */
    @Test
    void aDatabaseThatFailsToOpenForAnotherReasonStillAbortsTheBoot() throws Exception {
      final File lockFile = new File(ROOT + "/databases/bad/database.lck");
      try (final RandomAccessFile file = new RandomAccessFile(lockFile, "rw"); final FileLock lock = file.getChannel().lock()) {
        assertThat(lock.isValid()).isTrue();

        assertThatThrownBy(() -> newServer().start())
            .hasStackTraceContaining("locked by another process")
            .satisfies(e -> assertThat(ArcadeDBServer.isUnreadableFilesFailure(e)).isFalse());

        assertThat(server.isStarted()).isFalse();
      }
      assertThat(new File(ROOT + "/databases/bad")).as("nothing was deleted").isDirectory();
    }
  }

  /** A database of a running server that is registered, closed, and whose files went bad since: the drop and the restore. */
  @Nested
  class OnARunningServer extends BaseGraphServerTest {
    private static final String TARGET          = "unreadable15058";
    private static final String BACKUP_DIR_NAME = "test-backups-15058";
    private static final String BACKUP_CONFIG   = """
        {
          "version": 1,
          "enabled": true,
          "backupDirectory": "%s",
          "defaults": {
            "enabled": true,
            "runOnServer": "*",
            "schedule": { "type": "frequency", "frequencyMinutes": 9999 },
            "retention": { "maxFiles": 50 }
          }
        }
        """.formatted(BACKUP_DIR_NAME);

    @Override
    protected boolean isCreateDatabases() {
      return true;
    }

    @Override
    protected void onServerConfiguration(final ContextConfiguration config) {
      super.onServerConfiguration(config);

      final File configDir = new File("./target/config");
      configDir.mkdirs();
      write(new File(configDir, "backup.json"), BACKUP_CONFIG);

      final File backupDir = new File("./target/" + BACKUP_DIR_NAME);
      FileUtils.deleteRecursively(backupDir);
      backupDir.mkdirs();

      config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");
      config.setValue(GlobalConfiguration.SERVER_PLUGINS, "auto-backup:" + AutoBackupSchedulerPlugin.class.getName());
      config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);
    }

    @AfterEach
    void dropTheTarget() {
      final ArcadeDBServer server = getServer(0);
      final File directory = targetDirectory();
      new File(directory, "stuck").setWritable(true);
      try {
        if (server.isDatabaseOfServer(TARGET))
          new ServerControlPlane(server).dropDatabase(TARGET);
      } finally {
        FileUtils.deleteRecursively(directory);
      }
    }

    @AfterAll
    static void cleanUp() {
      new File("./target/config/backup.json").delete();
      FileUtils.deleteRecursively(new File("./target/" + BACKUP_DIR_NAME));
    }

    @Test
    void aClosedDatabaseWhoseFilesWentBadCanBeDropped() {
      final ServerControlPlane controlPlane = registeredClosedAndUnreadable();

      controlPlane.dropDatabase(TARGET);

      assertThat(targetDirectory()).doesNotExist();
      assertThat(getServer(0).existsDatabase(TARGET)).isFalse();
      assertThat(getServer(0).isDatabaseOfServer(TARGET)).isFalse();

      // the name is free again, and the hold of the drop is released
      controlPlane.createDatabase(TARGET);
      assertThat(getServer(0).getDatabaseForOperator(TARGET).isOpen()).isTrue();
    }

    /**
     * Issue #15083: the drop of an unreadable database is a drop like the others, so the meters tagged with the name of the
     * database go with it. It deregistered the database only, and the series stayed in every scrape for the life of the JVM.
     */
    @Test
    void theDropOfAnUnreadableDatabaseTakesItsMetricSeriesWithIt() {
      final ServerControlPlane controlPlane = registeredClosedAndUnreadable();
      try {
        new MicrometerQueryMetricsRecorder(getServer(0)).record("drop15083", TARGET, "sql", "query", 1_000L);
        assertThat(Metrics.globalRegistry.find("arcadedb.query.duration").tag("protocol", "drop15083").tag("db", TARGET).timers())
            .as("precondition: the database has a series").hasSize(1);

        controlPlane.dropDatabase(TARGET);

        assertThat(targetDirectory()).doesNotExist();
        assertThat(Metrics.globalRegistry.find("arcadedb.query.duration").tag("protocol", "drop15083").tag("db", TARGET).timers())
            .as("the series go with the dropped database").isEmpty();
      } finally {
        MicrometerQueryMetricsRecorder.invalidateTimerCache();
        new ArrayList<>(Metrics.globalRegistry.find("arcadedb.query.duration").tag("protocol", "drop15083").meters())
            .forEach(Metrics.globalRegistry::remove);
      }
    }

    /**
     * The open a drop starts with refuses a database somebody else holds, but an unparseable configuration.json fails it before
     * the lock is asked. The drop of an unreadable database asks the lock itself: the files of a database that is open elsewhere
     * are not deleted.
     */
    @Test
    void anUnreadableDatabaseHeldElsewhereIsNotDropped() throws Exception {
      final ServerControlPlane controlPlane = registeredClosedAndUnreadable();
      final File lockFile = new File(targetDirectory(), "database.lck");

      try (final RandomAccessFile file = new RandomAccessFile(lockFile, "rw"); final FileLock lock = file.getChannel().lock()) {
        assertThat(lock.isValid()).isTrue();

        assertThatThrownBy(() -> controlPlane.dropDatabase(TARGET)).isInstanceOf(LockException.class)
            .hasMessageContaining("locked by another process");

        assertThat(new File(targetDirectory(), LocalSchema.SCHEMA_FILE_NAME)).as("nothing was deleted").exists();
        assertThat(getServer(0).isDatabaseOfServer(TARGET)).as("still a database of the server").isTrue();
      }

      // the hold of the refused drop is released: once the lock is free, the drop goes through
      controlPlane.dropDatabase(TARGET);
      assertThat(targetDirectory()).doesNotExist();
      assertThat(getServer(0).isDatabaseOfServer(TARGET)).isFalse();
    }

    /**
     * A drop that leaves files behind must not answer that the database is gone: the next request, or the next boot, would find
     * it again. Skipped where the process may delete anything (root).
     */
    @Test
    void aDropThatLeavesFilesBehindFails() {
      final ServerControlPlane controlPlane = registeredClosedAndUnreadable();
      final File stuck = new File(targetDirectory(), "stuck");
      assertThat(stuck.mkdirs()).isTrue();
      write(new File(stuck, "file"), "x");
      assumeTrue(stuck.setWritable(false) && !Files.isWritable(stuck.toPath()), "this process deletes from a read-only directory");

      assertThatThrownBy(() -> controlPlane.dropDatabase(TARGET)).isInstanceOf(DatabaseOperationException.class)
          .hasMessageContaining("could not all be deleted");

      assertThat(targetDirectory()).isDirectory();
      assertThat(getServer(0).isDatabaseOfServer(TARGET)).as("still a database of the server").isTrue();

      // the hold of the failed drop is released: once the files can be deleted, the drop goes through
      assertThat(stuck.setWritable(true)).isTrue();
      controlPlane.dropDatabase(TARGET);
      assertThat(targetDirectory()).doesNotExist();
      assertThat(getServer(0).isDatabaseOfServer(TARGET)).isFalse();
    }

    /**
     * Issue #14365: the same retry for a database that was healthy and open. Its failed drop deletes the schema with the rest and
     * leaves the name registered, closed, over a directory that holds no database anymore. The retry must delete what is left
     * instead of answering that the database does not exist, which left a name that could be neither dropped nor created again
     * until the server restarted.
     */
    @Test
    void aDropOfAnOpenDatabaseThatLeavesFilesBehindCanBeRetried() {
      final ArcadeDBServer server = getServer(0);
      final ServerControlPlane controlPlane = new ServerControlPlane(server);
      controlPlane.createDatabase(TARGET);
      assertThat(server.getDatabaseForOperator(TARGET).isOpen()).isTrue();

      final File stuck = new File(targetDirectory(), "stuck");
      assertThat(stuck.mkdirs()).isTrue();
      write(new File(stuck, "file"), "x");
      assumeTrue(stuck.setWritable(false) && !Files.isWritable(stuck.toPath()), "this process deletes from a read-only directory");

      try {
        assertThatThrownBy(() -> controlPlane.dropDatabase(TARGET)).isInstanceOf(DatabaseOperationException.class);

        assertThat(new File(stuck, "file")).as("what the drop could not delete").exists();
        assertThat(new File(targetDirectory(), LocalSchema.SCHEMA_FILE_NAME)).as("the schema went with the rest").doesNotExist();
        assertThat(server.isDatabaseOfServer(TARGET)).as("still a database of the server").isTrue();
        // no database is created in what is left, by an operator or by a client
        assertThatThrownBy(() -> server.getDatabaseForOperator(TARGET)).isInstanceOf(DatabaseNotFoundException.class);
        assertThat(new File(targetDirectory(), LocalSchema.SCHEMA_FILE_NAME)).doesNotExist();
      } finally {
        stuck.setWritable(true);
      }

      controlPlane.dropDatabase(TARGET);
      assertThat(targetDirectory()).doesNotExist();
      assertThat(server.isDatabaseOfServer(TARGET)).isFalse();

      // and the name is free again
      controlPlane.createDatabase(TARGET);
      assertThat(server.getDatabaseForOperator(TARGET).isOpen()).isTrue();
      controlPlane.dropDatabase(TARGET);
      assertThat(targetDirectory()).doesNotExist();
    }

    @Test
    void restoreBackupWithOverwriteReplacesAClosedDatabaseWhoseFilesWentBad() throws Exception {
      final ServerControlPlane controlPlane = registeredClosedAndUnreadable();
      final String archive = triggerBackupAndGetFileName();

      controlPlane.restoreBackup(getDatabaseName(), archive, TARGET, true, ServerControlPlane.ProgressListener.NOOP);

      assertThat(getServer(0).getDatabaseForOperator(TARGET).countType(VERTEX1_TYPE_NAME, false)).isEqualTo(1);
    }

    /**
     * The other shape: the unreadable database is not registered (what the boot leaves). The restore finds nothing to drop and
     * replaces the directory, which never needed the database to open.
     */
    @Test
    void restoreBackupWithOverwriteReplacesAnUnreadableDatabaseThatIsNotRegistered() throws Exception {
      final ServerControlPlane controlPlane = new ServerControlPlane(getServer(0));
      controlPlane.createDatabase(TARGET);
      controlPlane.closeDatabase(TARGET);
      assertThat(getServer(0).existsDatabase(TARGET)).isFalse();
      write(new File(targetDirectory(), LocalDatabase.CONFIGURATION_FILE_NAME), "");
      final String archive = triggerBackupAndGetFileName();

      controlPlane.restoreBackup(getDatabaseName(), archive, TARGET, true, ServerControlPlane.ProgressListener.NOOP);

      assertThat(getServer(0).getDatabaseForOperator(TARGET).countType(VERTEX1_TYPE_NAME, false)).isEqualTo(1);
    }

    /** Leaves {@link #TARGET} registered and closed, with a configuration.json that cannot be parsed. */
    private ServerControlPlane registeredClosedAndUnreadable() {
      final ArcadeDBServer server = getServer(0);
      final ServerControlPlane controlPlane = new ServerControlPlane(server);
      controlPlane.createDatabase(TARGET);
      server.getDatabaseForOperator(TARGET).getEmbedded().close();
      write(new File(targetDirectory(), LocalDatabase.CONFIGURATION_FILE_NAME), "");

      assertThat(server.existsDatabase(TARGET)).as("registered, closed").isTrue();
      assertThatThrownBy(() -> server.getDatabaseForOperator(TARGET)).as("and it cannot be opened")
          .matches(ArcadeDBServer::isUnreadableFilesFailure);
      return controlPlane;
    }

    private File targetDirectory() {
      return new File(
          getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator + TARGET);
    }

    private String triggerBackupAndGetFileName() throws Exception {
      final HttpResponse<String> triggered = postCommand("trigger backup " + getDatabaseName());
      assertThat(triggered.statusCode()).as(triggered.body()).isEqualTo(200);

      final HttpResponse<String> listed = postCommand("list backups " + getDatabaseName());
      assertThat(listed.statusCode()).as(listed.body()).isEqualTo(200);

      final JSONArray backups = new JSONObject(listed.body()).getJSONArray("backups");
      assertThat(backups.length()).isPositive();
      return backups.getJSONObject(backups.length() - 1).getString("fileName");
    }

    private HttpResponse<String> postCommand(final String command) throws Exception {
      final HttpRequest request = HttpRequest.newBuilder()
          .uri(new URI(getServerHttpUrl("/api/v1/server")))
          .header("Authorization",
              "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
          .build();
      return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }
  }

  /** Which open failures count as "the files of the database cannot be read". */
  @Nested
  class FailureClassification {
    @Test
    void onlyAJsonFailureInTheCauseChainIsAnUnreadableFilesFailure() {
      assertThat(ArcadeDBServer.isUnreadableFilesFailure(new JSONException("Invalid JSON object format:"))).isTrue();
      assertThat(ArcadeDBServer.isUnreadableFilesFailure(
          new DatabaseOperationException("Error on creating new database instance", new JSONException("Invalid JSON")))).isTrue();

      assertThat(ArcadeDBServer.isUnreadableFilesFailure(null)).isFalse();
      assertThat(ArcadeDBServer.isUnreadableFilesFailure(new LockException("Database 'x' is locked by another process"))).isFalse();
      assertThat(ArcadeDBServer.isUnreadableFilesFailure(
          new DatabaseOperationException("Error on creating new database instance", new IOException("Input/output error")))).isFalse();
    }

    @Test
    void aCauseChainThatLoopsEnds() {
      final RuntimeException first = new RuntimeException("first");
      final RuntimeException second = new RuntimeException("second", first);
      first.initCause(second);

      // preemptive: a walk that never ends is failed from another thread, not waited for
      assertThat(assertTimeoutPreemptively(Duration.ofSeconds(60), () -> ArcadeDBServer.isUnreadableFilesFailure(first))).isFalse();
    }
  }
}
