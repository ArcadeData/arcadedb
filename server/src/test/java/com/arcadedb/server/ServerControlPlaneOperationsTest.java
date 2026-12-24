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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MaintenanceCoordinator.Operation;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.backup.BackupCoordinator;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.utility.FileUtils;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Operator commands of {@code ServerControlPlane} at the layer every transport shares: the exclusive-operation slot of
 * {@code close database} and {@code drop database}, {@code create database} through the HA implementation, the backup
 * commands, and the profiler start response.
 */
class ServerControlPlaneOperationsTest {
  // Regression: #7469 close database takes the per-database exclusive-operation slot
  /**
   * Issue #7469, the residue left over when {@code create database} and {@code drop database} were enrolled in the
   * per-database exclusive-operation slot (#7441 and #7641). {@code ServerControlPlane.closeDatabase} took neither the
   * slot nor the restore name claim, so it could close the open instance out from under a backup, an export or an
   * import of the same database - every one of which reads or writes THROUGH that instance. The archive is half
   * written and the operation that was writing it loses its database, with nothing said to either caller: the same
   * silent failure the drop used to be, by another route.
   * <p>
   * Fixed by adding {@link Operation#CLOSE} to the enum and taking the slot in {@code closeDatabase}. It conflicts
   * with everything, as {@link Operation#DROP} does.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CloseDatabaseSlot {
    @RegisterExtension
    static final ServedDatabases SERVED = new ServedDatabases();

    private static final String DB_NAME = "close7469db";

    @Test
    void closeDatabaseIsRefusedWhileABackupIsRunning() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      server.returns("getBackupCoordinator", coordinator);

      assertThat(coordinator.begin(DB_NAME, Operation.BACKUP)).isNull();
      try {
        final ServerControlPlane controlPlane = new ServerControlPlane(server);

        assertThatThrownBy(() -> controlPlane.closeDatabase(DB_NAME))
            .as("closing the instance a backup is streaming from must not be admitted")
            .isInstanceOf(ServerControlPlane.OperationInProgressException.class)
            .hasMessageContaining(DB_NAME);

        // NOT EVEN LOOKED UP: THE REFUSAL HAPPENS BEFORE ANYTHING IS TOUCHED
        assertThat(server.calls("getDatabaseForOperator")).doesNotContain(List.of(DB_NAME));
        assertThat(server.calls("removeDatabase")).doesNotContain(List.of(DB_NAME));
      } finally {
        coordinator.end(DB_NAME, Operation.BACKUP);
      }
    }

    @Test
    void closeDatabaseIsRefusedWhileAnExportOrAnImportIsRunning() {
      for (final Operation running : new Operation[] { Operation.EXPORT, Operation.IMPORT, Operation.RESTORE }) {
        final BackupCoordinator coordinator = new BackupCoordinator();
        final FakeArcadeDBServer server = FakeArcadeDBServer.create();
        server.returns("getBackupCoordinator", coordinator);

        assertThat(coordinator.begin(DB_NAME, running)).isNull();
        try {
          assertThatThrownBy(() -> new ServerControlPlane(server).closeDatabase(DB_NAME))
              .as("a close must be refused while %s of the same database is running", running.phrase())
              .isInstanceOf(ServerControlPlane.OperationInProgressException.class);
        } finally {
          coordinator.end(DB_NAME, running);
        }
      }
    }

    /**
     * The other direction, which is the half that matters for the backup: a backup started while a close of the same
     * database is in flight must be refused too, or the slot would only be a one-way check.
     */
    @Test
    void anOperationIsRefusedWhileACloseHoldsTheSlot() {
      final BackupCoordinator coordinator = new BackupCoordinator();

      assertThat(coordinator.begin(DB_NAME, Operation.CLOSE)).isNull();
      assertThat(coordinator.begin(DB_NAME, Operation.BACKUP)).isEqualTo(Operation.CLOSE);
      assertThat(coordinator.begin(DB_NAME, Operation.EXPORT)).isEqualTo(Operation.CLOSE);
      assertThat(coordinator.begin(DB_NAME, Operation.CLOSE)).isEqualTo(Operation.CLOSE);

      coordinator.end(DB_NAME, Operation.CLOSE);
      assertThat(coordinator.isInProgress(DB_NAME)).isFalse();
    }

    /** The success path: the close proceeds and hands the slot back, so the database is genuinely free afterwards. */
    @Test
    void closeDatabaseSucceedsAndReleasesItsSlotAfterwards() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      final ServerDatabase database = SERVED.open(DB_NAME);

      server.returns("getBackupCoordinator", coordinator);
      server.on("getDatabaseForOperator", args -> Objects.equals(args[0], DB_NAME) ? database : null);

      new ServerControlPlane(server).closeDatabase(DB_NAME);

      assertThat(database.isOpen()).as("the close reached the database").isFalse();
      assertThat(server.calls("removeDatabase")).containsOnlyOnce(List.of(DB_NAME));

      assertThat(coordinator.begin(DB_NAME, Operation.BACKUP)).isNull();
      coordinator.end(DB_NAME, Operation.BACKUP);
      assertThat(coordinator.isInProgress(DB_NAME)).isFalse();
    }

    /**
     * A close that throws - most commonly because no database by that name is open - must still release its slot, or
     * one failed admin command would block every later backup, restore, import and export of that database until the
     * server restarts.
     */
    @Test
    void aFailedCloseStillReleasesItsSlot() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();

      server.returns("getBackupCoordinator", coordinator);
      server.on("getDatabaseForOperator", args -> {
        if (Objects.equals(args[0], DB_NAME))
          throw new IllegalArgumentException("Database '" + DB_NAME + "' not found");
        return null;
      });

      assertThatThrownBy(() -> new ServerControlPlane(server).closeDatabase(DB_NAME))
          .isInstanceOf(IllegalArgumentException.class);

      assertThat(coordinator.isInProgress(DB_NAME)).isFalse();
    }
  }

  // Regression: #7641 drop database takes the per-database exclusive-operation slot
  /**
   * Issue #7641: {@code drop database} used to delete a whole database directory without consulting
   * {@link BackupCoordinator} at all - the one whole-database delete left unslotted after issue #7384 gave a
   * restore the same per-database reservation. A {@code trigger backup}, {@code restore database} or
   * {@code import database} running on the same database was no obstacle: the drop deleted the directory out from
   * under whichever of those was reading or writing it.
   * <p>
   * The fix gives {@code dropDatabase} the slot as the new {@link Operation#DROP}, which - like {@link Operation#RESTORE}
   * - conflicts with every other kind, because a drop destroys the directory unconditionally and with no replacement.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DropDatabaseSlot {
    @RegisterExtension
    static final ServedDatabases SERVED = new ServedDatabases();

    private static final String DB_NAME = "drop7641db";

    @Test
    void dropDatabaseIsRefusedWhileABackupIsRunning() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      server.on("existsDatabase", args -> Objects.equals(args[0], DB_NAME));
      server.returns("getBackupCoordinator", coordinator);

      assertThat(coordinator.begin(DB_NAME, Operation.BACKUP)).isNull();
      try {
        final ServerControlPlane controlPlane = new ServerControlPlane(server);

        assertThatThrownBy(() -> controlPlane.dropDatabase(DB_NAME))
            .as("a drop must not be admitted while a backup of the same database is running")
            .isInstanceOf(ServerControlPlane.OperationInProgressException.class)
            .hasMessageContaining(DB_NAME);

        // NOTHING WAS TOUCHED: THE DATABASE WAS NEVER EVEN LOOKED UP TO BE DROPPED
        assertThat(server.calls("getDatabaseForOperator")).doesNotContain(List.of(DB_NAME));
        assertThat(server.calls("removeDatabase")).doesNotContain(List.of(DB_NAME));
      } finally {
        coordinator.end(DB_NAME, Operation.BACKUP);
      }
    }

    @Test
    void dropDatabaseIsRefusedWhileARestoreIsRunning() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      server.on("existsDatabase", args -> Objects.equals(args[0], DB_NAME));
      server.returns("getBackupCoordinator", coordinator);

      assertThat(coordinator.begin(DB_NAME, Operation.RESTORE)).isNull();
      try {
        final ServerControlPlane controlPlane = new ServerControlPlane(server);

        assertThatThrownBy(() -> controlPlane.dropDatabase(DB_NAME))
            .isInstanceOf(ServerControlPlane.OperationInProgressException.class);

        assertThat(server.calls("getDatabaseForOperator")).doesNotContain(List.of(DB_NAME));
      } finally {
        coordinator.end(DB_NAME, Operation.RESTORE);
      }
    }

    @Test
    void dropDatabaseIsRefusedWhileAnExportIsRunning() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      server.on("existsDatabase", args -> Objects.equals(args[0], DB_NAME));
      server.returns("getBackupCoordinator", coordinator);

      // EXPORT IS THE ONE KIND ADMITTED WITHOUT LIMIT (issue #7450) - IT MUST STILL REFUSE A DROP
      assertThat(coordinator.begin(DB_NAME, Operation.EXPORT)).isNull();
      try {
        final ServerControlPlane controlPlane = new ServerControlPlane(server);

        assertThatThrownBy(() -> controlPlane.dropDatabase(DB_NAME))
            .isInstanceOf(ServerControlPlane.OperationInProgressException.class);
      } finally {
        coordinator.end(DB_NAME, Operation.EXPORT);
      }
    }

    /**
     * A drop conflicts with everything, so it is also refused when nothing but ANOTHER drop of the same database is
     * mid-flight - two concurrent drops racing each other are exactly the same hazard as a restore racing a drop.
     */
    @Test
    void twoConcurrentDropsOfOneDatabaseExcludeEachOther() {
      final BackupCoordinator coordinator = new BackupCoordinator();

      assertThat(coordinator.begin(DB_NAME, Operation.DROP)).isNull();
      assertThat(coordinator.begin(DB_NAME, Operation.DROP)).isEqualTo(Operation.DROP);

      coordinator.end(DB_NAME, Operation.DROP);
      assertThat(coordinator.isInProgress(DB_NAME)).isFalse();
    }

    /**
     * The success path: nothing else is running, so the drop proceeds and releases its own reservation afterwards -
     * the database is genuinely free again, not merely reported free.
     */
    @Test
    void dropDatabaseSucceedsAndReleasesItsSlotAfterwards() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      // A real database, NOT AN HAReplicatedDatabase, SO dropDatabaseClusterWide TAKES THE NON-HA, LOCAL-DELETE BRANCH
      final ServerDatabase database = SERVED.open(DB_NAME);
      final File directory = new File(database.getDatabasePath());

      server.on("existsDatabase", args -> Objects.equals(args[0], DB_NAME));
      server.returns("getBackupCoordinator", coordinator);
      server.on("getDatabaseForOperator", args -> Objects.equals(args[0], DB_NAME) ? database : null);

      final ServerControlPlane controlPlane = new ServerControlPlane(server);
      controlPlane.dropDatabase(DB_NAME);

      assertThat(database.isOpen()).isFalse();
      assertThat(directory).as("the drop deleted the database's files").doesNotExist();
      assertThat(server.calls("removeDatabase")).containsOnlyOnce(List.of(DB_NAME));

      // THE SLOT WAS RELEASED: A FRESH RESERVATION OF ANY KIND IS ADMITTED RIGHT AFTER
      assertThat(coordinator.begin(DB_NAME, Operation.DROP)).isNull();
      coordinator.end(DB_NAME, Operation.DROP);
      assertThat(coordinator.isInProgress(DB_NAME)).isFalse();
    }

    /**
     * A drop that throws while dropping must still release its slot - the failure is the caller's to see, not a
     * reservation leaked for the life of the server.
     */
    @Test
    void aFailedDropStillReleasesItsSlot() {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      // The drop itself is scripted on the embedded database; the server-side handle around it is the real one
      final DatabaseInternal embedded = mock(DatabaseInternal.class);
      when(embedded.getEmbedded()).thenReturn(embedded);
      final ServerDatabase database = new ServerDatabase(null, embedded);

      server.on("existsDatabase", args -> Objects.equals(args[0], DB_NAME));
      server.returns("getBackupCoordinator", coordinator);
      server.on("getDatabaseForOperator", args -> Objects.equals(args[0], DB_NAME) ? database : null);
      doThrow(new RuntimeException("boom")).when(embedded).drop();

      final ServerControlPlane controlPlane = new ServerControlPlane(server);

      assertThatThrownBy(() -> controlPlane.dropDatabase(DB_NAME)).hasMessageContaining("boom");

      assertThat(coordinator.begin(DB_NAME, Operation.DROP)).isNull();
      coordinator.end(DB_NAME, Operation.DROP);
    }

    /**
     * Two real threads calling {@code dropDatabase} on one database at the same instant: exactly one delete happens,
     * the loser is told why rather than silently re-dropping, and neither leaks the slot. Either refusal is correct -
     * the loser may arrive while the winner still holds the slot
     * ({@link ServerControlPlane.OperationInProgressException}) or after it released ({@link IllegalArgumentException},
     * "does not exist").
     * <p>
     * WHAT THIS DOES NOT PIN, so nobody later reads more into a green run than is there: it does not discriminate the
     * existence check being INSIDE the reservation rather than before it (review of PR #7649). It was checked against
     * both orderings and passes on both. The interleaving only the reordering rules out - the loser reads
     * {@code existsDatabase() == true}, the winner then takes the slot, deletes and releases, and the loser goes on to
     * take the freed slot and drop an already-dropped database through a stale {@link ServerDatabase} handle - needs
     * the loser suspended between its check and its {@code beginExclusive}, and that point exists only in the code the
     * fix removed. Reaching it from a test means latching on {@code server.getBackupCoordinator()} and giving the
     * fixed ordering a timed escape so it does not simply deadlock, which pins this method's internal call sequence
     * rather than its behaviour. The reordering is argued at the call site instead; this test guards the invariants
     * above, which is what a later change to the slot or the check would break.
     */
    @Test
    @Timeout(30)
    void twoConcurrentDropDatabaseCallsDeleteItExactlyOnce() throws Exception {
      final BackupCoordinator coordinator = new BackupCoordinator();
      final FakeArcadeDBServer server = FakeArcadeDBServer.create();
      // The drop itself is scripted on the embedded database; the server-side handle around it is the real one
      final DatabaseInternal embedded = mock(DatabaseInternal.class);
      when(embedded.getEmbedded()).thenReturn(embedded);
      final ServerDatabase database = new ServerDatabase(null, embedded);

      // THE DATABASE STOPS EXISTING THE MOMENT IT IS DROPPED, WHICH IS WHAT THE LOSER MUST BE ABLE TO OBSERVE
      final AtomicBoolean exists = new AtomicBoolean(true);
      server.on("existsDatabase", args -> Objects.equals(args[0], DB_NAME) ? exists.get() : false);
      server.returns("getBackupCoordinator", coordinator);
      server.on("getDatabaseForOperator", args -> Objects.equals(args[0], DB_NAME) ? database : null);
      doAnswer(invocation -> {
        assertThat(exists.getAndSet(false)).as("the directory was deleted twice").isTrue();
        return null;
      }).when(embedded).drop();

      final ServerControlPlane controlPlane = new ServerControlPlane(server);

      final CyclicBarrier startTogether = new CyclicBarrier(2);
      final List<Throwable> failures = new ArrayList<>();
      final List<Thread> droppers = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        final Thread dropper = new Thread(() -> {
          try {
            startTogether.await();
            controlPlane.dropDatabase(DB_NAME);
          } catch (final Throwable t) {
            synchronized (failures) {
              failures.add(t);
            }
          }
        }, "drop-racer-7641-" + i);
        droppers.add(dropper);
        dropper.start();
      }
      for (final Thread dropper : droppers)
        dropper.join(20_000);

      // EXACTLY ONE DELETE, AND THE OTHER CALLER WAS TOLD WHY RATHER THAN SILENTLY RE-DROPPING
      verify(embedded, times(1)).drop();
      assertThat(server.calls("removeDatabase")).containsOnlyOnce(List.of(DB_NAME));
      assertThat(failures).hasSize(1);
      assertThat(failures.get(0)).isInstanceOfAny(ServerControlPlane.OperationInProgressException.class,
          IllegalArgumentException.class);

      // AND NO SLOT WAS LEAKED BY EITHER OF THEM
      assertThat(coordinator.isInProgress(DB_NAME)).isFalse();
    }
  }

  // Regression: #10880 list backups published an unreadable archive as a zero-byte backup dated 1970
  /**
   * Issue #10880: {@code list backups} published an archive it could not stat as {@code "size":0,"lastModified":0}, a zero-byte
   * backup dated 1970, and logged nothing. The common cause is the retention sweep deleting the archive under the listing, which a
   * dangling symbolic link reproduces deterministically: the name is listed, the stat fails with {@code NoSuchFileException}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ListBackupsUnreadableArchive extends BaseGraphServerTest {
    private Path                     backupDir;
    // the permissions the shared backup root had before the test, given back as they were
    private Set<PosixFilePermission> rootPermissions;

    @BeforeEach
    void prepareBackupDirectory() throws IOException {
      backupDir = new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_BACKUP_DIRECTORY),
          getDatabaseName()).toPath();
      FileUtils.deleteRecursively(backupDir.toFile());
      Files.createDirectories(backupDir);
      if (isPosix())
        rootPermissions = Files.getPosixFilePermissions(backupDir.getParent());
    }

    @AfterEach
    void removeBackupDirectory() throws IOException {
      if (backupDir != null) {
        // the backup root is shared with every other backup test of the module: give it back the access it had, and the
        // test's own directory the access its deletion needs, or what is left behind fails the next test
        if (rootPermissions != null) {
          Files.setPosixFilePermissions(backupDir.getParent(), rootPermissions);
          if (Files.exists(backupDir, LinkOption.NOFOLLOW_LINKS))
            Files.setPosixFilePermissions(backupDir, PosixFilePermissions.fromString("rwx------"));
        }
        FileUtils.deleteRecursively(backupDir.toFile());
        assertThat(backupDir).as("the test leaves nothing behind").doesNotExist();
      }
    }

    @Test
    void onlyRegularFilesAreListedWithTheNumbersReadFromThem() throws IOException {
      final Path real = writeArchive("120000");

      // A directory with an archive's name is not an archive anybody can restore or delete
      Files.createDirectories(backupDir.resolve(getDatabaseName() + "-backup-20261028-140000.zip"));

      final JSONObject listing = listBackups();
      assertOnlyListed(listing, real);
    }

    @Test
    void anArchiveRemovedUnderTheListingIsNotListedWithMadeUpNumbers() throws IOException {
      final Path real = writeArchive("120000");

      // What an archive removed by the retention sweep under the listing looks like to the stat: listed, then gone
      final Path removed = backupDir.resolve(getDatabaseName() + "-backup-20261028-130000.zip");
      boolean linked;
      try {
        Files.createSymbolicLink(removed, backupDir.resolve("does-not-exist.zip"));
        linked = true;
      } catch (final UnsupportedOperationException | IOException | SecurityException e) {
        // Windows without the symbolic link privilege: the case cannot be built here
        linked = false;
      }
      assumeThat(linked).as("symbolic links can be created").isTrue();

      try {
        assertOnlyListed(listBackups(), real);
      } finally {
        // a recursive delete that asks File.exists() never sees a dangling link
        Files.deleteIfExists(removed);
      }
    }

    @Test
    void aDatabaseWithNoBackupDirectoryHasNoBackups() {
      FileUtils.deleteRecursively(backupDir.toFile());

      final JSONObject listing = listBackups();
      assertThat(listing.getJSONArray("backups").length()).isZero();
      assertThat(listing.getLong("totalCount")).isZero();
      assertThat(listing.getLong("totalSize")).isZero();
    }

    @Test
    void aDirectoryThatCannotBeListedIsATypedCommandFailure() throws IOException {
      writeArchive("120000");
      assumePosix();
      Files.setPosixFilePermissions(backupDir, PosixFilePermissions.fromString("---------"));
      // A superuser lists it anyway: nothing to test there
      assumeThat(Files.isReadable(backupDir)).isFalse();

      assertListingFails();
    }

    /** Files.isDirectory() answers false for a directory the server cannot reach, which used to read as "no backups". */
    @Test
    void aDirectoryThatCannotBeReachedIsATypedCommandFailureNotAnEmptyList() throws IOException {
      writeArchive("120000");
      assumePosix();
      Files.setPosixFilePermissions(backupDir.getParent(), PosixFilePermissions.fromString("---------"));
      assumeThat(Files.isDirectory(backupDir)).as("the directory is out of reach").isFalse();

      assertListingFails();
    }

    private Path writeArchive(final String time) throws IOException {
      final Path archive = backupDir.resolve(getDatabaseName() + "-backup-20261028-" + time + ".zip");
      Files.write(archive, new byte[4096]);
      return archive;
    }

    private JSONObject listBackups() {
      return new ServerControlPlane(getServer(0)).listBackups(getDatabaseName());
    }

    private void assertOnlyListed(final JSONObject listing, final Path archive) throws IOException {
      final JSONArray backups = listing.getJSONArray("backups");
      assertThat(backups.length()).as("only the archive whose attributes were read is listed").isEqualTo(1);
      final JSONObject backup = backups.getJSONObject(0);
      assertThat(backup.getString("fileName")).isEqualTo(archive.getFileName().toString());
      assertThat(backup.getLong("size")).isEqualTo(4096L);
      assertThat(backup.getLong("lastModified")).isEqualTo(Files.getLastModifiedTime(archive).toMillis());
      assertThat(backup.getString("timestamp")).isEqualTo("2026-10-28T12:00");

      assertThat(listing.getLong("totalCount")).isEqualTo(1L);
      assertThat(listing.getLong("totalSize")).isEqualTo(4096L);
    }

    private void assertListingFails() {
      assertThatThrownBy(this::listBackups)
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("Error listing backups for database '" + getDatabaseName() + "'");
    }

    private void assumePosix() {
      assumeThat(isPosix()).as("POSIX permissions").isTrue();
    }

    private boolean isPosix() {
      return backupDir.getFileSystem().supportedFileAttributeViews().contains("posix");
    }
  }

  // Regression: #7394 profiler start reports the timeout that actually applies
  /**
   * Issue #7394 item 4: a recording started with no timeout was documented as open-ended and was not.
   * <p>
   * Three surfaces said that a {@code timeoutSeconds} of zero records until the profiler is stopped - this
   * class's javadoc, {@code ProfilerStartRequest.timeout_seconds} in the proto, and
   * {@code RemoteGrpcServer.profilerStart}. {@link ServerQueryProfiler#start(int)} does
   * {@code timeoutSec > 0 ? timeoutSec : DEFAULT_TIMEOUT_SECONDS}, so both spellings of "no timeout" get 60
   * seconds and an auto-stop timer, and a caller planning a long capture found its recording already stopped.
   * <p>
   * The bounded default stays - an unattended recording keeps every server query on the
   * {@code ProfilingResultSet} wrapping path, so "records forever unless someone remembers" is not the safer
   * behaviour - and is reported instead. The start response now carries the timeout that will actually apply,
   * so a caller can tell when its recording ends without having to know the default.
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/7394">issue #7394</a>
   */
  @Nested
  class ProfilerStartTimeout {
    private FakeArcadeDBServer  server;
    private ServerQueryProfiler profiler;
    private ServerControlPlane  controlPlane;

    @BeforeEach
    void setup(@TempDir final Path rootPath) {
      // stop() persists the run under <rootPath>/profiler, so the server is rooted in the test's own directory
      server = FakeArcadeDBServer.create(rootPath, new ContextConfiguration());
      profiler = new ServerQueryProfiler(server);
      server.queryProfiler(profiler);
      controlPlane = new ServerControlPlane(server);
    }

    @AfterEach
    void teardown() {
      if (profiler != null && profiler.isRecording())
        profiler.stop();
    }

    @Test
    void aZeroTimeoutReportsTheDefaultItActuallyGets() {
      final JSONObject response = controlPlane.profilerStart(0);

      assertThat(response.getBoolean("recording")).isTrue();
      assertThat(response.getInt("timeoutSeconds")).isEqualTo(60);
      assertThat(profiler.getTimeoutSeconds()).isEqualTo(60);
    }

    @Test
    void aNegativeTimeoutReportsTheSameDefault() {
      final JSONObject response = controlPlane.profilerStart(-1);

      assertThat(response.getInt("timeoutSeconds")).isEqualTo(60);
    }

    @Test
    void anExplicitTimeoutIsReportedBackUnchanged() {
      final JSONObject response = controlPlane.profilerStart(300);

      assertThat(response.getInt("timeoutSeconds")).isEqualTo(300);
      assertThat(profiler.getTimeoutSeconds()).isEqualTo(300);
    }

    /**
     * Starting an already-recording profiler is a no-op, so the reported timeout has to be the one the live
     * recording is running under - not the one this call asked for and did not get.
     */
    @Test
    void aSecondStartReportsTheTimeoutOfTheRecordingThatIsActuallyRunning() {
      controlPlane.profilerStart(300);

      final JSONObject response = controlPlane.profilerStart(5);

      assertThat(response.getInt("timeoutSeconds")).isEqualTo(300);
      assertThat(profiler.getTimeoutSeconds()).isEqualTo(300);
    }
  }

  // Regression: #11848
  // The cluster-wide create of {@link ServerControlPlane} used to create the database on this node and only then
  // replicate it, so a replication that never committed left a database on this node that no other node had. With high
  // availability active the create now belongs to {@link HAServerPlugin#createDatabaseInCluster}, whose apply creates the
  // database on every node, and the control plane creates nothing itself.
  // <p>
  // Like {@code Issue7401ServerControlPlaneConnectClusterTest} this boots a real single-node {@link ArcadeDBServer}, which has
  // no HA implementation of its own because the {@code server} module does not depend on {@code arcadedb-ha-raft}, and
  // supplies the HA behaviour through a hand-written plugin. The Raft side of the contract (an entry that never commits leaves
  // no database on any node) is {@code Issue11848CreateDatabaseUncommittedIT} in that module.
  @Nested
  class CreateDatabaseThroughHa extends StaticBaseServerTest {
    private static final String NAME = "created11848";

    private ArcadeDBServer     server;
    private ServerControlPlane controlPlane;

    @BeforeEach
    @Override
    public void beginTest() {
      super.beginTest();

      final ContextConfiguration config = new ContextConfiguration();
      config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");
      config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, DEFAULT_PASSWORD_FOR_TESTS);
      config.setValue(GlobalConfiguration.SERVER_HTTP_IO_THREADS, 2);
      config.setValue(GlobalConfiguration.TYPE_DEFAULT_BUCKETS, 2);

      server = new ArcadeDBServer(config);
      server.start();
      assertThat(server.getStatus()).isEqualTo(ArcadeDBServer.STATUS.ONLINE);
      assertThat(server.getHA()).isNull();

      controlPlane = new ServerControlPlane(server);
    }

    @AfterEach
    @Override
    public void endTest() {
      try {
        if (server != null && server.isStarted()) {
          // The stub only exists to answer the create: dropping through it would be asked to replicate a drop it knows nothing of
          server.setHA(null);
          if (server.existsDatabase(NAME))
            controlPlane.dropDatabase(NAME);
          server.stop();
        }
      } finally {
        super.endTest();
      }
    }

    /**
     * The control plane asks the HA implementation first and creates nothing before it answers: a database it had created by
     * then is the copy that nothing removes when the entry never commits.
     */
    @Test
    void theControlPlaneCreatesNothingBeforeTheHaImplementationDid() {
      final CreatingHAPlugin ha = new CreatingHAPlugin();
      server.setHA(ha);

      final ServerDatabase created = controlPlane.createDatabase(NAME);

      assertThat(ha.asked).containsExactly(NAME);
      assertThat(ha.existedWhenAsked).as("the database existed when the HA implementation was asked").isFalse();
      assertThat(created.getName()).isEqualTo(NAME);
      assertThat(server.existsDatabase(NAME)).isTrue();
    }

    /**
     * The apply of the entry can fail on this node (it quarantines the database) or a drop can follow it before the caller looks.
     * Either way the create is not reported as done: the caller would get a handle to nothing.
     */
    @Test
    void aCreateWhoseApplyRegisteredNothingOnThisServerIsReportedAsAFailure() {
      final HAServerPlugin ha = new InertHAPlugin() {
        @Override
        public boolean createDatabaseInCluster(final String databaseName) {
          asked.add(databaseName);
          return true;
        }
      };
      server.setHA(ha);

      assertThatThrownBy(() -> controlPlane.createDatabase(NAME)).isInstanceOf(DatabaseOperationException.class)
          .hasMessageContaining("'" + NAME + "'").hasMessageContaining("has not registered it");

      assertNoDatabase();
    }

    /** A name the HA implementation refuses reaches the caller as it is and leaves nothing on this server. */
    @Test
    void aRefusalOfTheHaImplementationReachesTheCallerAndLeavesNothingBehind() {
      final HAServerPlugin ha = new InertHAPlugin() {
        @Override
        public boolean createDatabaseInCluster(final String databaseName) {
          throw new DatabaseAlreadyExistsException("Database '" + databaseName + "' already exists");
        }
      };
      server.setHA(ha);

      assertThatThrownBy(() -> controlPlane.createDatabase(NAME)).isInstanceOf(DatabaseAlreadyExistsException.class)
          .hasMessageContaining(NAME);

      assertNoDatabase();
    }

    /**
     * An HA implementation that replicates no database creation keeps the interface default, so the create stays local, as it
     * is without any HA implementation.
     */
    @Test
    void anHaImplementationThatReplicatesNoCreationLeavesTheLocalCreate() {
      final InertHAPlugin ha = new InertHAPlugin();
      server.setHA(ha);

      final ServerDatabase created = controlPlane.createDatabase(NAME);

      assertThat(created.getName()).isEqualTo(NAME);
      assertThat(server.existsDatabase(NAME)).isTrue();
      assertThat(ha.asked).as("the default is answered without recording anything").isEmpty();
      assertThat(ha.createDatabaseInCluster(NAME)).as("the interface default").isFalse();
    }

    @Test
    void withoutHaTheDatabaseIsCreatedLocally() {
      final ServerDatabase created = controlPlane.createDatabase(NAME);

      assertThat(created.getName()).isEqualTo(NAME);
      assertThat(server.existsDatabase(NAME)).isTrue();
    }

    /** The check does not create: the name is free afterwards, which is what lets the apply create it. */
    @Test
    void aFreeNameIsAcceptedAndNothingIsCreated() {
      assertThatCode(() -> server.checkDatabaseCanBeCreated(NAME)).doesNotThrowAnyException();

      assertNoDatabase();
    }

    /** The refusal of the check is the refusal of the create it stands for, so a caller is told the same either way. */
    @Test
    void aRegisteredNameIsRefusedAsACreateWouldRefuseIt() {
      server.createDatabase(NAME, ComponentFile.MODE.READ_WRITE);

      assertThatThrownBy(() -> server.checkDatabaseCanBeCreated(NAME)).isInstanceOf(DatabaseAlreadyExistsException.class)
          .hasMessage("Database '" + NAME + "' already exists");
      assertThatThrownBy(() -> server.createDatabase(NAME, ComponentFile.MODE.READ_WRITE)).isInstanceOf(
          DatabaseAlreadyExistsException.class).hasMessage("Database '" + NAME + "' already exists");
    }

    /** A database on disk the registry does not list (closed for idleness, not loaded yet) is as taken as a registered one. */
    @Test
    void aNameWhoseFilesAreOnDiskButNotRegisteredIsRefused() {
      final String path = databaseDirectory() + File.separator + NAME;
      final Database onDisk = new DatabaseFactory(path).create();
      try {
        assertThat(server.existsDatabase(NAME)).isFalse();

        assertThatThrownBy(() -> server.checkDatabaseCanBeCreated(NAME)).isInstanceOf(DatabaseAlreadyExistsException.class)
            .hasMessage("Database '" + NAME + "' already exists");
        assertThatThrownBy(() -> server.createDatabase(NAME, ComponentFile.MODE.READ_WRITE)).isInstanceOf(
            DatabaseAlreadyExistsException.class);
      } finally {
        onDisk.drop();
      }
    }

    /** The name is validated before any path is built from it. */
    @Test
    void aNameThatLeavesTheDatabaseDirectoryIsRefused() {
      assertThatThrownBy(() -> server.checkDatabaseCanBeCreated("../" + NAME)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> server.checkDatabaseCanBeCreated(" ")).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> server.checkDatabaseCanBeCreated(null)).isInstanceOf(IllegalArgumentException.class);
    }

    private void assertNoDatabase() {
      assertThat(server.existsDatabase(NAME)).as("'%s' is registered", NAME).isFalse();
      assertThat(server.getAvailableDatabaseNames()).as("'%s' is listed", NAME).doesNotContain(NAME);
      assertThat(new File(databaseDirectory(), NAME)).as("the directory of '%s'", NAME).doesNotExist();
    }

    private String databaseDirectory() {
      return server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY);
    }

    /** Answers the create the way the Raft plugin does: the apply of the entry creates the database, here. */
    private class CreatingHAPlugin extends InertHAPlugin {
      private boolean existedWhenAsked = true;

      @Override
      public boolean createDatabaseInCluster(final String databaseName) {
        asked.add(databaseName);
        existedWhenAsked = server.existsDatabase(databaseName);
        server.createDatabase(databaseName, ComponentFile.MODE.READ_WRITE);
        return true;
      }
    }

    /** An {@link HAServerPlugin} with nothing to do, that records the names it was asked to create. */
    private static class InertHAPlugin implements HAServerPlugin {
      final List<String> asked = new ArrayList<>();

      @Override
      public ELECTION_STATUS getElectionStatus() {
        return ELECTION_STATUS.DONE;
      }

      @Override
      public void startService() {
      }

      @Override
      public boolean isLeader() {
        return true;
      }

      @Override
      public String getLeaderName() {
        return null;
      }

      @Override
      public String getClusterName() {
        return "test";
      }

      @Override
      public Map<String, Object> getStats() {
        return Collections.emptyMap();
      }

      @Override
      public int getConfiguredServers() {
        return 1;
      }

      @Override
      public String getLeaderAddress() {
        return null;
      }

      @Override
      public String getReplicaAddresses() {
        return "";
      }

      @Override
      public void shutdownRemoteServer(final String serverName) {
      }

      @Override
      public void disconnectCluster() {
      }
    }
  }

  // Regression: #15760
  // A restore or an import whose install entry is committed, or may still commit, dropped the copy the other servers are about to
  // fetch. The Raft side is {@code RaftRestoreDatabase3NodesIT} in the ha-raft module; here a proxy that is also an
  // {@link HAReplicatedDatabase} supplies the failure of the install.
  @Nested
  class InstallOutcomeOfRestoreAndImport extends StaticBaseServerTest {
    private static final String SOURCE = "source15760";
    private static final String TARGET = "target15760";

    private ArcadeDBServer     server;
    private ServerControlPlane controlPlane;
    private Path               archive;
    private RuntimeException   installFailure;
    private RuntimeException   dropFailure;
    private boolean            dropApplied = true;

    @BeforeEach
    @Override
    public void beginTest() {
      super.beginTest();

      final ContextConfiguration config = new ContextConfiguration();
      config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");
      config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, DEFAULT_PASSWORD_FOR_TESTS);
      config.setValue(GlobalConfiguration.SERVER_HTTP_IO_THREADS, 2);
      config.setValue(GlobalConfiguration.TYPE_DEFAULT_BUCKETS, 2);
      config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);

      server = new ArcadeDBServer(config);
      server.start();
      controlPlane = new ServerControlPlane(server);

      final ServerDatabase source = server.createDatabase(SOURCE, ComponentFile.MODE.READ_WRITE);
      source.command("sql", "CREATE DOCUMENT TYPE Restored");
      source.transaction(() -> source.newDocument("Restored").save());
      final String file = source.command("sql", "BACKUP DATABASE").next().getProperty("backupFile");
      archive = Path.of(server.getRootPath(), "backups", SOURCE, file);
      assertThat(archive).exists();
    }

    @AfterEach
    @Override
    public void endTest() {
      try {
        if (server != null && server.isStarted()) {
          installFailure = null;
          dropFailure = null;
          dropApplied = true;
          for (final String name : List.of(SOURCE, TARGET))
            if (server.existsDatabase(name))
              controlPlane.dropDatabase(name);
          server.stop();
        }
        if (archive != null)
          FileUtils.deleteRecursively(archive.getParent().toFile());
      } finally {
        super.endTest();
      }
    }

    @Test
    void restoreDatabaseKeepsTheCopyWhenTheOutcomeIsUnknown() {
      failInstallWith(new TransactionOutcomeUnknownException("dispatched"));
      assertOutcomeUnknown(this::restoreDatabase);
      assertRestoredCopyIsKept();
    }

    @Test
    void restoreDatabaseKeepsTheCopyWhenTheInstallIsCommitted() {
      failInstallWith(new TransactionCommittedRemotelyException("committed by the majority"));
      assertThatThrownBy(this::restoreDatabase).isSameAs(installFailure);
      assertRestoredCopyIsKept();
    }

    @Test
    void restoreDatabaseDropsTheCopyOnADefiniteFailure() {
      failInstallWith(new TransactionException("refused"));
      assertThatThrownBy(this::restoreDatabase).isSameAs(installFailure);
      assertNoTarget();
    }

    /** The previous database is gone from the whole cluster by then, so the restored copy is the only one left. */
    @Test
    void restoreBackupWithOverwriteKeepsTheCopyWhenTheOutcomeIsUnknown() {
      server.createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
      failInstallWith(new TransactionOutcomeUnknownException("dispatched"));
      assertOutcomeUnknown(this::restoreBackup);
      assertRestoredCopyIsKept();
    }

    @Test
    void restoreBackupWithOverwriteKeepsTheCopyWhenTheInstallIsCommitted() {
      server.createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
      failInstallWith(new TransactionCommittedRemotelyException("committed by the majority"));
      assertThatThrownBy(this::restoreBackup).isSameAs(installFailure);
      assertRestoredCopyIsKept();
    }

    @Test
    void restoreBackupDropsTheCopyOnADefiniteFailure() {
      failInstallWith(new TransactionException("refused"));
      assertThatThrownBy(this::restoreBackup).isSameAs(installFailure);
      assertNoTarget();
    }

    /** The previous database is dropped on the cluster: giving up would leave neither that one nor the restored one. */
    @Test
    void restoreBackupWithOverwriteGoesOnAfterADropThatIsCommitted() {
      server.createDatabase(TARGET, ComponentFile.MODE.READ_WRITE);
      dropFailure = new TransactionCommittedRemotelyException("committed by the majority");
      failInstallWith(null);
      restoreBackup();
      assertRestoredCopyIsKept();
    }

    /** This server still has to delete the previous database, and would delete the restored files with it. */
    @Test
    void restoreBackupWithOverwriteStopsWhenTheCommittedDropIsNotAppliedHere() {
      server.createDatabase(TARGET, ComponentFile.MODE.READ_WRITE).command("sql", "CREATE DOCUMENT TYPE Previous");
      dropFailure = new TransactionCommittedRemotelyException("committed by the majority");
      dropApplied = false;
      failInstallWith(null);
      assertThatThrownBy(this::restoreBackup).isInstanceOf(CommandExecutionException.class).hasCause(dropFailure);
      assertThat(server.getDatabaseForOperator(TARGET).getSchema().existsType("Previous")).isTrue();
    }

    @Test
    void importDatabaseKeepsTheDatabaseWhenTheOutcomeIsUnknown() {
      failInstallWith(new TransactionOutcomeUnknownException("dispatched"));
      assertOutcomeUnknown(this::importDatabase);
      assertThat(server.existsDatabase(TARGET)).isTrue();
    }

    @Test
    void importDatabaseLoadsTheDataWhenTheCreationIsCommitted(@TempDir final Path directory) throws IOException {
      final Path csv = Files.writeString(directory.resolve("people.csv"), "id,name\n1,Jay\n2,Joe\n");
      failInstallWith(new TransactionCommittedRemotelyException("committed by the majority"));

      final JSONObject report = controlPlane.importDatabase(TARGET, "file://" + csv.toAbsolutePath(),
          ServerControlPlane.ProgressListener.NOOP);

      assertThat(report).isNotNull();
      final Database imported = server.getDatabaseForOperator(TARGET);
      assertThat(imported.getSchema().getTypes().stream().mapToLong(t -> imported.countType(t.getName(), false)).sum()).isEqualTo(2);
    }

    @Test
    void importDatabaseDropsTheDatabaseOnADefiniteFailure() {
      failInstallWith(new TransactionException("refused"));
      assertThatThrownBy(this::importDatabase).isSameAs(installFailure);
      assertNoTarget();
    }

    private void restoreDatabase() {
      controlPlane.restoreDatabase(TARGET, "file://" + archive.toAbsolutePath(), ServerControlPlane.ProgressListener.NOOP);
    }

    private void restoreBackup() {
      controlPlane.restoreBackup(SOURCE, archive.getFileName().toString(), TARGET, true, ServerControlPlane.ProgressListener.NOOP);
    }

    /** Not a source the importer can read: an import that starts fails in the importer, one that does not in the install. */
    private void importDatabase() {
      controlPlane.importDatabase(TARGET, "file://" + archive.toAbsolutePath(), ServerControlPlane.ProgressListener.NOOP);
    }

    /** From here on every database is a replicated one whose install fails with {@code failure}, or succeeds when it is null. */
    private void failInstallWith(final RuntimeException failure) {
      installFailure = failure;
      server.setDatabaseWrapper(this::wrap);
      server.rewrapDatabases();
    }

    private DatabaseInternal wrap(final LocalDatabase database) {
      return (DatabaseInternal) Proxy.newProxyInstance(getClass().getClassLoader(),
          new Class<?>[] { DatabaseInternal.class, HAReplicatedDatabase.class }, (proxy, method, args) -> {
            if (method.getDeclaringClass() == HAReplicatedDatabase.class) {
              switch (method.getName()) {
              case "createInReplicas":
                if (installFailure != null)
                  throw installFailure;
                return null;
              case "dropInReplicas":
                if (dropApplied)
                  server.dropLocalDatabase(database, database.getName());
                if (dropFailure != null)
                  throw dropFailure;
                return null;
              default:
                return method.isDefault() ? InvocationHandler.invokeDefault(proxy, method, args) : null;
              }
            }
            try {
              return method.invoke(database, args);
            } catch (final InvocationTargetException e) {
              throw e.getCause();
            }
          });
    }

    private void assertOutcomeUnknown(final ThrowingCallable command) {
      assertThatThrownBy(command).isInstanceOf(TransactionOutcomeUnknownException.class).hasNoCause()
          .hasSuppressedException(installFailure)
          .hasMessageContaining("'" + TARGET + "'").hasMessageContaining("unknown").hasMessageContaining("is kept")
          .hasMessageContaining("before retrying");
    }

    private void assertRestoredCopyIsKept() {
      assertThat(server.existsDatabase(TARGET)).as("'%s' is registered", TARGET).isTrue();
      assertThat(server.getDatabaseForOperator(TARGET).countType("Restored", true)).isEqualTo(1);
    }

    private void assertNoTarget() {
      assertThat(server.existsDatabase(TARGET)).as("'%s' is registered", TARGET).isFalse();
      assertThat(new File(server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), TARGET))
          .doesNotExist();
    }
  }

  // Regression: #12405
  // Issues #12405 and #12406. The archive that the SQL {@code BACKUP DATABASE '<name>'} statement writes under a name of the caller's
  // choice could not be listed, restored or deleted by the backup commands, which wanted {@code -backup-} in the name, although the
  // reference says an archive written there is visible to all of them (#12405). And every refusal of a restore answered the same
  // label, {@code Cannot execute command}, and a truncated archive answered 500 (#12406).
  @Nested
  class BackupCommandsAddressEveryArchive extends BaseGraphServerTest {
    @Test
    void anArchiveWithANameOfItsOwnIsListedRestoredAndDeleted() throws Exception {
      final String name = uniqueName("listed");
      final Path archive = backUpAs(name);
      assertThat(archive).exists();

      final Response list = server("list backups " + getDatabaseName());
      assertThat(list.status).as(list.body).isEqualTo(200);
      assertThat(list.body).as("the archive is listed").contains(name);

      final Response restore = server("restore backup " + getDatabaseName() + " " + name + " as restored12405");
      assertThat(restore.status).as(restore.body).isEqualTo(200);
      assertThat(server("list databases").body).as("the restored database exists").contains("restored12405");

      final Response delete = server("delete backup " + getDatabaseName() + " " + name);
      assertThat(delete.status).as(delete.body).isEqualTo(200);
      assertThat(archive).as("the archive is gone").doesNotExist();

      server("drop database restored12405");
    }

    @Test
    void everyRefusalNamesItsReasonInTheLabelAndIsA400() throws Exception {
      final String name = uniqueName("refused");
      final Path archive = backUpAs(name);

      final Response missing = server("restore backup " + getDatabaseName() + " nothere12405.zip as target12405");
      assertThat(missing.status).as(missing.body).isEqualTo(400);
      assertThat(label(missing)).contains("Backup file not found: nothere12405.zip");

      final Response badName = server("restore backup " + getDatabaseName() + " notanarchive.txt as target12405");
      assertThat(badName.status).as(badName.body).isEqualTo(400);
      assertThat(label(badName)).contains("Invalid backup file name: notanarchive.txt");

      final Response taken = server("restore backup " + getDatabaseName() + " " + name + " as " + getDatabaseName());
      assertThat(taken.status).as(taken.body).isEqualTo(400);
      assertThat(label(taken)).contains("already exists").contains("Enable overwrite");

      assertThat(server("list databases").body).as("no database was left behind").doesNotContain("target12405");
      Files.deleteIfExists(archive);
    }

    @Test
    void aTruncatedArchiveIsABadInputNotAServerFault() throws Exception {
      final Path archive = backUpAs(uniqueName("whole"));
      final byte[] whole = Files.readAllBytes(archive);
      final String truncatedName = uniqueName("truncated");
      final Path truncated = archive.resolveSibling(truncatedName);
      Files.write(truncated, Arrays.copyOf(whole, whole.length / 2));

      final Response response = server("restore backup " + getDatabaseName() + " " + truncatedName + " as truncatedtarget12405");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(label(response)).contains("Invalid backup archive");
      assertThat(server("list databases").body).as("nothing is left behind").doesNotContain("truncatedtarget12405");
      Files.deleteIfExists(truncated);
      Files.deleteIfExists(archive);
    }

    @Test
    void aTextFileNamedZipIsABadInputNotAServerFault() throws Exception {
      final Path archive = backUpAs(uniqueName("host"));
      final String fakeName = uniqueName("notzip");
      final Path fake = archive.resolveSibling(fakeName);
      Files.write(fake, "this is not a zip archive".getBytes(StandardCharsets.UTF_8));

      final Response response = server("restore backup " + getDatabaseName() + " " + fakeName + " as notziptarget12405");

      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(label(response)).contains("Invalid backup archive");
      assertThat(server("list databases").body).as("nothing is left behind").doesNotContain("notziptarget12405");
      Files.deleteIfExists(fake);
      Files.deleteIfExists(archive);
    }

    // Regression: #14829
    // An archive that passes the content checks of the restore but does not open as a database (here: no dictionary file) was
    // swapped into place and failed only at its first open, after the swap: the directory stayed under the database's name and
    // aborted the next start of the server, and with overwrite the database it replaced was already gone.
    @Test
    void anArchiveThatDoesNotOpenIsRefusedBeforeAnythingIsReplaced() throws Exception {
      final Path archive = backUpAs(uniqueName("complete"));
      final String cutName = uniqueName("nodictionary");
      final Path cut = archive.resolveSibling(cutName);
      int dictionaries = 0;
      try (final ZipFile in = new ZipFile(archive.toFile()); final ZipOutputStream out = new ZipOutputStream(Files.newOutputStream(cut))) {
        for (final ZipEntry entry : Collections.list(in.entries())) {
          if (entry.getName().endsWith(".dict")) {
            ++dictionaries;
            continue;
          }
          out.putNextEntry(new ZipEntry(entry.getName()));
          in.getInputStream(entry).transferTo(out);
          out.closeEntry();
        }
      }
      assertThat(dictionaries).as("the fixture left the dictionary file out").isEqualTo(1);

      final File databases = new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
      try {
        final Response fresh = server("restore backup " + getDatabaseName() + " " + cutName + " as unopenable14829");
        assertThat(fresh.status).as(fresh.body).isEqualTo(400);
        assertThat(label(fresh)).contains("Invalid backup archive");
        assertThat(fresh.body).as("refused for the reason the open gave, not for another").contains("Dictionary file not found");
        assertThat(new File(databases, "unopenable14829")).as("no directory is left under the database's name").doesNotExist();

        assertThat(server("create database kept14829").status).isEqualTo(200);
        final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/server")).toURL().openConnection();
        final Response replacing = post(connection,
            new JSONObject().put("command", "restore backup " + getDatabaseName() + " " + cutName + " as kept14829").put("overwrite", true));
        assertThat(replacing.status).as(replacing.body).isEqualTo(400);
        assertThat(label(replacing)).contains("Invalid backup archive");
        assertThat(replacing.body).contains("Dictionary file not found");
        assertThat(getServer(0).existsDatabase("kept14829")).as("the database the restore would have replaced is still there").isTrue();
        assertThat(getServer(0).getDatabaseForOperator("kept14829").isOpen()).isTrue();

        assertThat(databases.list()).as("no temporary directory of the restore is left behind")
            .noneMatch(name -> name.contains("restore-tmp-") || name.contains(".restore-"));
      } finally {
        server("drop database kept14829");
        FileUtils.deleteRecursively(new File(databases, "unopenable14829"));
        Files.deleteIfExists(cut);
        Files.deleteIfExists(archive);
      }
    }

    @Test
    void aCommandMissingItsArgumentsNamesItsUsageInTheLabelAndIsA400() throws Exception {
      final String[][] cases = {
          { "delete backup " + getDatabaseName(), "Usage: delete backup <database> <fileName>" },
          { "restore backup " + getDatabaseName(), "Usage: restore backup <database> <fileName> as <targetDatabase>" },
          { "restore backup " + getDatabaseName() + " as usagetarget12405", "Usage: restore backup <database> <fileName> as <targetDatabase>" },
          { "restore database usagetarget12405", "Usage: restore database <name> <url>" } };

      for (final String[] c : cases) {
        final Response response = server(c[0]);
        assertThat(response.status).as("%s -> %s", c[0], response.body).isEqualTo(400);
        assertThat(label(response)).as(c[0]).isEqualTo(c[1]);
      }
      assertThat(server("list databases").body).as("no database was left behind").doesNotContain("usagetarget12405");
    }

    /** A name no earlier run of the suite used: the backup refuses to overwrite an archive, and the backup folder outlives a test. */
    private static String uniqueName(final String purpose) {
      return purpose + "12405-" + System.nanoTime() + ".zip";
    }

    /** Writes an archive with the SQL statement under a name of the caller's choice and answers its path. */
    private Path backUpAs(final String name) throws Exception {
      final HttpURLConnection connection =
          (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/command/" + getDatabaseName())).toURL().openConnection();
      final Response response = post(connection, new JSONObject().put("language", "sql").put("command", "BACKUP DATABASE '" + name + "'"));
      assertThat(response.status).as(response.body).isEqualTo(200);
      final String file = new JSONObject(response.body).getJSONArray("result").getJSONObject(0).getString("backupFile");
      // the statement answers the name; the archive lives in the database's folder under the server's backup directory
      return Path.of(getServer(0).getRootPath(), "backups", getDatabaseName(), file);
    }

    private static String label(final Response response) {
      return new JSONObject(response.body).getString("error");
    }

    private Response server(final String command) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/server")).toURL().openConnection();
      return post(connection, new JSONObject().put("command", command));
    }

    private static Response post(final HttpURLConnection connection, final JSONObject payload) throws Exception {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Content-Type", "application/json");
      final String credentials =
          Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
      connection.setRequestProperty("Authorization", "Basic " + credentials);
      connection.setDoOutput(true);
      try (final OutputStream out = connection.getOutputStream()) {
        out.write(payload.toString().getBytes(StandardCharsets.UTF_8));
      }
      try {
        final int status = connection.getResponseCode();
        final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        final String body = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, body);
      } finally {
        connection.disconnect();
      }
    }

    private record Response(int status, String body) {
    }
  }
}
