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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.timeseries.ListedSealedStore;
import com.arcadedb.engine.timeseries.TimeSeriesSealedInstallLock;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * Consistency of the TimeSeries sealed stores with the HA cluster verify and the snapshot ship: they are checksummed,
 * captured at the window's t0, and a store replaced after t0 is detected.
 */
class SealedStoreSnapshotAndVerifyTest {

  /**
   * Issue #7338: {@code POST /api/v1/cluster/verify/{database}} built its checksum map by iterating the PAGE FILE
   * list - the snapshot window's own list on one path, {@code FileManager.getFiles()} on the other - and a
   * {@code .ts.sealed} store is in neither. It is opened with raw {@code RandomAccessFile}/{@code FileChannel} I/O
   * and never registered as a {@code ComponentFile}, so it was never checksummed and never compared.
   * <p>
   * That is the worst file to leave out of a divergence detector. The sealed store is replicated OUT OF BAND -
   * {@code ArcadeStateMachine.applySealedBlobs} ships it as a blob rather than through the page WAL (issue #4382) -
   * which is precisely the side channel a verify exists to police. A follower whose sealed store failed to install,
   * installed a stale slice sequence, or was repaired by hand reported a fully matching checksum set while holding
   * different historical samples from the leader.
   * <p>
   * The mutation test is the point: the same computation is asserted to MATCH before the sealed store is touched
   * and to DIFFER after, so it cannot pass by never having looked.
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/7338">issue #7338</a>
   */
  @Nested
  class VerifyChecksums {

    private static final String DATABASE_PATH = "target/databases/verify-sealed-stores";
    private static final String TYPE          = "Reading";
    private static final long   BASE_TS       = 1_700_000_000_000L;
    private static final int    SAMPLES       = 20_000;
    /** A wait that is EXPECTED to expire: it IS the assertion. A stall can only make it more true. */
    private static final long   BLOCKED_PROBE_MS = 2_000L;
    /**
     * Budget for a thread to reach the lock it is expected to park on. Generous on purpose: a wider bound cannot
     * turn a passing run red, it only decides how long a genuinely broken test takes to say so.
     */
    private static final long   PARK_WAIT_MS     = 30_000L;

    @BeforeEach
    @AfterEach
    void clean() {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
      FileUtils.deleteRecursively(new File(DATABASE_PATH));
    }

    @AfterEach
    void closeHandler() {
      handler.close();
    }

    /**
     * Both paths of the handler - the point-in-time window and the flush-suspension fallback - must carry the
     * sealed stores, because a cluster can have a node on each and their maps are compared file by file.
     */
    // Regression for #7338: both paths checksum the sealed stores
    @Test
    void bothPathsChecksumTheSealedStores() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final List<String> sealed = sealedFileNames(db);
        assertThat(sealed).as("the fixture must actually have sealed something, or this proves nothing").isNotEmpty();

        GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);
        final JSONObject viaSnapshot = localChecksums(db);
        GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(false);
        final JSONObject viaSuspension = localChecksums(db);

        assertThat(viaSnapshot.keySet()).containsAll(sealed);
        assertThat(viaSuspension.keySet()).containsAll(sealed);
        for (final String name : sealed)
          assertThat(viaSnapshot.getLong(name))
              .as("%s must CRC identically on both paths, or a mixed-build cluster reports divergence", name)
              .isEqualTo(viaSuspension.getLong(name));
      }
    }

    /**
     * The regression itself: a sealed store that differs between two nodes has to show up as a differing checksum.
     * The "before" assertion is what keeps this from passing vacuously - it proves the two maps agreed until the
     * file was changed.
     */
    // Regression for #7338: a diverged sealed store changes the checksum
    @Test
    void aDivergedSealedStoreChangesTheChecksum() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final String sealedName = sealedFileNames(db).getFirst();

        final JSONObject before = localChecksums(db);
        assertThat(localChecksums(db).getLong(sealedName))
            .as("a verify that compared this node against an untouched copy of itself must MATCH first")
            .isEqualTo(before.getLong(sealedName));

        // Stand in for "a follower whose sealed store diverged": flip one byte of the compacted image, which is
        // exactly what an install that landed the wrong slice sequence leaves behind.
        corruptOneByte(new File(db.getDatabasePath(), sealedName));

        final JSONObject after = localChecksums(db);
        assertThat(after.getLong(sealedName))
            .as("a diverged sealed store is the divergence this endpoint exists to report")
            .isNotEqualTo(before.getLong(sealedName));

        for (final String name : before.keySet())
          if (!name.equals(sealedName))
            assertThat(after.getLong(name)).as("%s must be untouched: only the sealed store changed", name)
                .isEqualTo(before.getLong(name));
      }
    }

    /** The detail list carries the sealed store under its own type rather than being filed as an index. */
    // Regression for #7338: a sealed store is reported as a time series file rather than an index
    @Test
    void aSealedStoreIsReportedAsATimeSeriesFileRatherThanAnIndex() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final String sealedName = sealedFileNames(db).getFirst();

        final JSONArray files = new JSONArray();
        handler.computeLocalChecksums(db, new JSONObject(), files);

        final Map<String, String> typeByName = new java.util.HashMap<>();
        for (int i = 0; i < files.length(); i++)
          typeByName.put(files.getJSONObject(i).getString("name"), files.getJSONObject(i).getString("type"));

        assertThat(typeByName)
            .as("'Reading_shard_0.ts.sealed' contains 'index' as a substring and used to be filed as one")
            .containsEntry(sealedName, "timeseries");
      }
    }

    /**
     * CodeRabbit on PR #7474: the collection pairs a page image fixed at t0 with sealed stores read LIVE, so it has
     * to hold TimeSeries compaction back across both - the same tear #7280 fixed for a backup and #7337 for a
     * follower's install. Here the consequence is not duplicated samples but a checksum set that never described
     * one state of this database, handed to a detector whose only job is to compare it with another node's.
     */
    // Regression for #7338: the collection holds compaction back while it pairs the two images
    @Test
    void theCollectionHoldsCompactionBackWhileItPairsTheTwoImages() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;

        // The pause is exclusive with a compaction in flight, so holding its write side proves the collection
        // waits: with no pause taken it would sail through and CRC whatever the compaction left half-swapped.
        final CountDownLatch collected = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();

        try (final TimeSeriesSealedInstallLock blocker = TimeSeriesSealedInstallLock.acquire(db,
            List.of(new TimeSeriesSealedInstallLock.ShardRef(TYPE, 0)), 30_000L)) {

          final Thread verifier = new Thread(() -> {
            try {
              handler.computeLocalChecksums(db, new JSONObject(), new JSONArray());
            } catch (final Throwable e) {
              failure.set(e);
            } finally {
              collected.countDown();
            }
          }, "issue7338-verify");
          verifier.setDaemon(true);
          verifier.start();

          // BEFORE the "still blocked" assertion, and this is the point of it (CodeRabbit on PR #7474): a bare
          // await() also expires when the verifier thread simply never got scheduled, so it would keep passing
          // after computeLocalChecksums stopped taking the pause at all. Waiting until the thread is provably
          // parked INSIDE TimeSeriesCompactionPause.acquire is what makes the assertion about the lock.
          awaitParkedIn(verifier, "TimeSeriesCompactionPause", "acquire");

          assertThat(collected.await(BLOCKED_PROBE_MS, TimeUnit.MILLISECONDS))
              .as("the collection must wait for an install in flight rather than photograph it halfway")
              .isFalse();

          blocker.close();

          assertThat(collected.await(60, TimeUnit.SECONDS)).isTrue();
          assertThat(failure.get()).isNull();
          verifier.join(60_000);
        }
      }
    }

    /**
     * CodeRabbit on PR #7474: a sealed store this node could not read used to be swallowed, leaving an answer
     * silently one file short while still claiming to cover sealed stores. A leader compares only its OWN checksum
     * keys, so that answer rolled up as agreement - the one outcome a divergence detector must never invent.
     */
    // Regression for #7338: a sealed store that cannot be read is reported rather than swallowed
    @Test
    void aSealedStoreThatCannotBeReadIsReportedRatherThanSwallowed() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final String sealedName = sealedFileNames(db).getFirst();
        final File sealed = new File(db.getDatabasePath(), sealedName);

        final JSONObject checksums = new JSONObject();
        assertThat(handler.computeLocalChecksums(db, checksums, new JSONArray()))
            .as("the premise: an intact store reports complete coverage, so the assertion below is about the "
                + "failure and not about the method always saying no")
            .isTrue();
        assertThat(checksums.keySet()).contains(sealedName);

        // Stand in for an I/O failure on the store: a directory of the same name cannot be read as a file.
        assertThat(sealed.delete()).isTrue();
        assertThat(sealed.mkdir()).isTrue();
        try {
          final JSONObject degraded = new JSONObject();
          assertThat(handler.computeLocalChecksums(db, degraded, new JSONArray()))
              .as("an answer that could not read a sealed store does not cover them, and has to say so")
              .isFalse();
          assertThat(degraded.keySet())
              .as("and it really is short of that file, which is exactly why claiming coverage was wrong")
              .doesNotContain(sealedName);
        } finally {
          assertThat(sealed.delete()).isTrue();
        }
      }
    }

    /** A database with no TimeSeries type pays nothing and answers exactly what it always did. */
    // Regression for #7338: a database without time series is unchanged
    @Test
    void aDatabaseWithoutTimeSeriesIsUnchanged() {
      try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        database.getSchema().createDocumentType("Plain");
        database.transaction(() -> database.newDocument("Plain").set("id", 1).save());

        final JSONObject checksums = localChecksums(db);
        assertThat(checksums.keySet()).isNotEmpty();
        assertThat(checksums.keySet().stream().anyMatch(n -> n.endsWith(TimeSeriesSealedStore.FILE_EXTENSION)))
            .isFalse();
      }
    }

    /**
     * Issue #14339: the sealed file of a dropped type whose deletion failed is still in the directory, but the snapshot ship leaves it
     * out, so a follower installed from it does not have it. Checksummed, it would read as missing on that follower.
     */
    @Test
    void theSealedFileOfADroppedTypeIsNotChecksummed() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        database.command("sql", "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1");
        database.transaction(() -> {
          for (int i = 0; i < 100; i++)
            database.command("sql", "INSERT INTO Doomed SET ts = ?, host = ?, value = ?", BASE_TS + i, "h", (double) i).close();
        });
        ((LocalTimeSeriesType) database.getSchema().getType("Doomed")).getEngine().compactAll();
        final String doomed = "Doomed_shard_0" + TimeSeriesSealedStore.FILE_EXTENSION;
        final Path sealed = Path.of(db.getDatabasePath(), doomed);
        final Path aside = sealed.resolveSibling("aside");
        FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
          FailPoints.disarm(point);
          try {
            Files.move(sealed, aside);
            Files.createDirectory(sealed);
            Files.createFile(sealed.resolve("child"));
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        });
        try {
          database.getSchema().dropType("Doomed");
        } finally {
          FailPoints.disarmAll();
        }
        Files.delete(sealed.resolve("child"));
        Files.delete(sealed);
        Files.move(aside, sealed);
        assertThat(sealed).as("the leftover the verify must leave out").exists();

        for (final boolean window : new boolean[] { true, false }) {
          GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(window);
          final JSONObject checksums = localChecksums(db);
          assertThat(checksums.keySet()).as("the scan still reaches the sealed store of a live type").contains(TYPE + "_shard_0.ts.sealed");
          assertThat(checksums.keySet()).doesNotContain(doomed);
        }
      }
    }

    /**
     * One handler for the whole class: the constructor creates a cached peer-query pool, and a fresh instance per
     * assertion would leak one per call. Closed in {@link #clean()}.
     */
    private final PostVerifyDatabaseHandler handler = new PostVerifyDatabaseHandler(null, null);

    /**
     * Blocks until {@code thread} is parked inside {@code className.methodName}, or fails.
     * <p>
     * The discriminator a "did it stay blocked?" assertion needs: an elapsed wait proves nothing on its own,
     * because a thread that was never scheduled produces exactly the same elapsed wait as one that is correctly
     * held. Reading the stack rather than only {@link Thread.State} is deliberate - a thread can be WAITING for
     * reasons that have nothing to do with the lock under test.
     */
    private static void awaitParkedIn(final Thread thread, final String className, final String methodName)
        throws InterruptedException {
      final long deadline = System.currentTimeMillis() + PARK_WAIT_MS;
      while (System.currentTimeMillis() < deadline) {
        final Thread.State state = thread.getState();
        if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING)
          for (final StackTraceElement frame : thread.getStackTrace())
            if (frame.getClassName().endsWith(className) && methodName.equals(frame.getMethodName()))
              return;
        if (state == Thread.State.TERMINATED)
          break;
        Thread.sleep(10);
      }
      throw new AssertionError("thread '" + thread.getName() + "' never parked in " + className + "." + methodName
          + " (state=" + thread.getState() + "); the block assertion that follows would have been vacuous");
    }

    private JSONObject localChecksums(final DatabaseInternal db) {
      final JSONObject checksums = new JSONObject();
      assertThat(handler.computeLocalChecksums(db, checksums, new JSONArray()))
          .as("a healthy database must report FULL sealed-store coverage, or every assertion here is about a "
              + "degraded answer instead of the normal one")
          .isTrue();
      return checksums;
    }

    private static List<String> sealedFileNames(final DatabaseInternal db) {
      final List<String> names = new ArrayList<>();
      for (final File file : TimeSeriesSealedStore.listSealedFiles(new File(db.getDatabasePath())))
        names.add(file.getName());
      names.sort(String::compareTo);
      return names;
    }

    private static void corruptOneByte(final File file) throws Exception {
      final byte[] bytes = Files.readAllBytes(file.toPath());
      assertThat(bytes.length).isGreaterThan(0);
      bytes[bytes.length - 1] = (byte) (bytes[bytes.length - 1] ^ 0xFF);
      Files.write(file.toPath(), bytes);
    }

    private Database createDatabaseWithSealedStore() throws Exception {
      final Database database = new DatabaseFactory(DATABASE_PATH).create();
      database.command("sql",
          "CREATE TIMESERIES TYPE " + TYPE + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1");

      final long[] timestamps = new long[SAMPLES];
      final Object[] hosts = new Object[SAMPLES];
      final Object[] values = new Object[SAMPLES];
      for (int i = 0; i < SAMPLES; i++) {
        timestamps[i] = BASE_TS + i * 1_000L;
        hosts[i] = "host_" + (i % 4);
        values[i] = (double) i;
      }
      final var engine = ((LocalTimeSeriesType) database.getSchema().getType(TYPE)).getEngine();
      engine.appendBatch(timestamps, new Object[][] { hosts, values });
      engine.compactAll();

      ((DatabaseInternal) database).getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
      return database;
    }
  }

  /**
   * Issue #7671: the HA snapshot ship pairs a {@code schema.json} captured at the window's t0 with a
   * {@code .ts.sealed} set it listed off the filesystem at some later moment, and #7456 removed the database read
   * lock that used to make those one observation.
   * <p>
   * The rationale #7456 recorded - "since #6114 the window carries those files itself [...] so there is nothing left
   * for the lock to protect" - accounted for {@code configuration.json} and {@code schema.json} only. A TimeSeries
   * sealed store is not a {@code FileManager} file, so it is in neither the window's file list nor the deferred
   * deletion that keeps a DROPPED page file readable until the window closes, and the only remaining exclusion on
   * that path is {@code TimeSeriesCompactionPause}, which excludes a compaction and not schema DDL. A
   * {@code DROP TYPE} landing mid-ship therefore deleted the shards while the t0 {@code schema.json} still declared
   * the type, and {@code addFileToZip}'s {@code exists()} guard dropped them from the archive silently - the #4831
   * completeness manifest certifying an archive that was genuinely incomplete, and the follower installing the
   * #6356 / #6839 "type whose sealed store fails to load" state by construction.
   * <p>
   * Two halves are asserted here, because the fix has two: the sealed set is now listed WITH the window under the
   * read lock, so it is the t0 set; and a store from that set that has gone away by the time it is read fails the
   * ship instead of being skipped.
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/7671">issue #7671</a>
   * @see SnapshotHttpHandler#streamThroughPointInTimeImage
   * @see SnapshotHttpHandler#addSealedStoresToZip
   */
  @Nested
  class ShipAtT0 {
    private static final String DATABASE_PATH = "target/databases/snapshot-ship-sealed-t0-7671";
    private static final String TYPE          = "Reading";
    private static final long   BASE_TS       = 1_700_000_000_000L;
    private static final int    SAMPLES       = 20_000;

    /**
     * A wait that is EXPECTED to expire: it IS the assertion that the capture is parked on the write lock. A stall
     * can only make it more true, so no wall-clock bound is being asserted.
     */
    private static final long BLOCKED_PROBE_MS = 2_000L;

    /**
     * Budget for a thread to get where it is going once nothing is in its way. Generous on purpose: a wider bound
     * cannot turn a passing run red, it only decides how long a genuinely broken test takes to say so.
     */
    private static final long PROGRESS_WAIT_MS = 60_000L;

    @BeforeEach
    @AfterEach
    void clean() {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
      FileUtils.deleteRecursively(new File(DATABASE_PATH));
    }

    /**
     * The headline claim, and the one that fails against the code this issue was filed on: the window and the sealed
     * listing are ONE observation, so no schema change can land between them.
     * <p>
     * Driven by holding the database WRITE lock - the lock every {@code recordFileChanges} DDL waits for - and
     * asserting the capture does not complete while it is held. Before the fix the window path took no database lock
     * at all, so the capture sailed straight past a held write lock and the short wait below returned {@code true}.
     */
    // Regression for #7671: the window and the sealed listing are captured under one read lock
    @Test
    void theWindowAndTheSealedListingAreCapturedUnderOneReadLock() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;

        final CountDownLatch writeLockHeld = new CountDownLatch(1);
        final CountDownLatch releaseWriteLock = new CountDownLatch(1);
        final CountDownLatch captured = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();

        final Thread ddl = new Thread(() -> db.executeInWriteLock(() -> {
          writeLockHeld.countDown();
          assertThat(releaseWriteLock.await(PROGRESS_WAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
          return null;
        }), "issue7671-write-lock");
        ddl.setDaemon(true);
        ddl.start();

        final Thread ship = new Thread(() -> {
          try {
            SnapshotHttpHandler.streamThroughPointInTimeImage(db, database.getName(), null,
                (image, pause) -> captured.countDown());
          } catch (final Throwable t) {
            failure.compareAndSet(null, t);
            captured.countDown();
          }
        }, "issue7671-ship");
        ship.setDaemon(true);

        assertThat(writeLockHeld.await(PROGRESS_WAIT_MS, TimeUnit.MILLISECONDS))
            .as("the fixture must actually hold the write lock, or the assertion below would be vacuous").isTrue();
        ship.start();

        assertThat(captured.await(BLOCKED_PROBE_MS, TimeUnit.MILLISECONDS))
            .as("the capture must wait for the schema write lock: a DDL statement landing between the window's t0 "
                + "and the sealed-store listing is exactly the pairing this lock exists to make atomic")
            .isFalse();

        releaseWriteLock.countDown();
        assertThat(captured.await(PROGRESS_WAIT_MS, TimeUnit.MILLISECONDS))
            .as("and it must proceed as soon as the write lock is free").isTrue();

        ship.join(PROGRESS_WAIT_MS);
        ddl.join(PROGRESS_WAIT_MS);
        assertThat(failure.get()).isNull();
      }
    }

    /**
     * The lock is over the CAPTURE and not over the transfer, which is the availability property #7456 bought and
     * this fix must not give back. A {@code DROP TYPE} issued from inside the streamer - i.e. while the ship would be
     * writing bytes to the follower - has to complete, not queue behind a lock held for the download's duration.
     */
    // Regression for #7671: the transfer itself still holds no database lock
    @Test
    void theTransferItselfStillHoldsNoDatabaseLock() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;

        final CountDownLatch streaming = new CountDownLatch(1);
        final CountDownLatch ddlDone = new CountDownLatch(1);
        final AtomicReference<Exception> ddlFailure = new AtomicReference<>();

        final Thread ddl = new Thread(() -> {
          try {
            assertThat(streaming.await(PROGRESS_WAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
            database.command("sql", "DROP TYPE " + TYPE);
          } catch (final Exception e) {
            ddlFailure.compareAndSet(null, e);
          } finally {
            ddlDone.countDown();
          }
        }, "issue7671-drop-during-transfer");
        ddl.setDaemon(true);
        ddl.start();

        final AtomicReference<Boolean> ddlCompletedInsideTheTransfer = new AtomicReference<>(false);
        SnapshotHttpHandler.streamThroughPointInTimeImage(db, database.getName(), null, (image, pause) -> {
          streaming.countDown();
          try {
            ddlCompletedInsideTheTransfer.set(ddlDone.await(PROGRESS_WAIT_MS, TimeUnit.MILLISECONDS));
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });

        ddl.join(PROGRESS_WAIT_MS);
        assertThat(ddlFailure.get()).isNull();
        assertThat(ddlCompletedInsideTheTransfer.get())
            .as("DDL must run alongside the snapshot ship: the read lock covers the capture, not the download")
            .isTrue();
      }
    }

    /**
     * The reported repro, end to end: a {@code DROP TYPE} of a TIMESERIES type lands after t0, so the sealed shards
     * the t0 {@code schema.json} still declares are gone by the time the ship reads them.
     * <p>
     * The assertion is that the archive FAILS rather than quietly omitting them. Skipping is what made the bug
     * silent: the manifest of #4831 records what was added, so a file never added is never missed, and the follower
     * extracts a database whose schema declares a TIMESERIES type with no sealed store.
     */
    // Regression for #7671: a type dropped after t0 fails the ship instead of silently shipping its schema without its data
    @Test
    void aTypeDroppedAfterT0FailsTheShipInsteadOfSilentlyShippingItsSchemaWithoutItsData() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final List<ListedSealedStore> sealedAtT0 = captureSealedSetAtT0(db, database.getName());
        assertThat(sealedAtT0).as("the fixture must actually have sealed something, or this proves nothing").isNotEmpty();

        database.command("sql", "DROP TYPE " + TYPE);
        assertThat(TimeSeriesSealedStore.listSealedFiles(new File(db.getDatabasePath())))
            .as("the drop must actually have deleted the sealed shards, or the assertion below proves nothing")
            .isEmpty();

        final List<SnapshotManager.ManifestEntry> manifest = new ArrayList<>();
        assertThatThrownBy(() -> archiveSealedStores(sealedAtT0, manifest))
            .as("a sealed store the archive's own schema declares must not be skipped")
            .hasMessageContaining(sealedAtT0.get(0).name())
            .hasMessageContaining("went away after the snapshot's point in time");

        assertThat(manifest)
            .as("and nothing may be recorded for it, so the completeness manifest cannot certify the hole")
            .noneMatch(entry -> entry.name().equals(sealedAtT0.get(0).name()));
      }
    }

    /**
     * The same hole reached without any DDL at all: a repair of a type whose engine never loaded takes no shard lock
     * (#7475) and an operator can always move a file. The ship's answer has to be the same, because what makes it
     * wrong is the archive contradicting its own {@code schema.json}, not how the file came to be missing.
     */
    // Regression for #7671: a sealed store removed out of band after t0 also fails the ship
    @Test
    void aSealedStoreRemovedOutOfBandAfterT0AlsoFailsTheShip() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final List<ListedSealedStore> sealedAtT0 = captureSealedSetAtT0(db, database.getName());
        assertThat(sealedAtT0).isNotEmpty();

        assertThat(sealedAtT0.get(0).file().delete()).isTrue();

        assertThatThrownBy(() -> archiveSealedStores(sealedAtT0, new ArrayList<>()))
            .hasMessageContaining(sealedAtT0.get(0).name());
      }
    }

    /**
     * The undisturbed path, which is what keeps the three assertions above from passing because the ship refuses
     * everything: every sealed store captured at t0 is archived, with one manifest entry each.
     */
    // Regression for #7671: the sealed stores captured at t0 are archived with a manifest entry each
    @Test
    void theSealedStoresCapturedAtT0AreArchivedWithAManifestEntryEach() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final List<ListedSealedStore> sealedAtT0 = captureSealedSetAtT0(db, database.getName());
        assertThat(sealedAtT0).isNotEmpty();

        final List<SnapshotManager.ManifestEntry> manifest = new ArrayList<>();
        archiveSealedStores(sealedAtT0, manifest);

        assertThat(manifest.stream().map(SnapshotManager.ManifestEntry::name))
            .containsExactlyInAnyOrderElementsOf(sealedAtT0.stream().map(ListedSealedStore::name).toList());
        for (final SnapshotManager.ManifestEntry entry : manifest)
          assertThat(entry.size()).as("%s must be archived whole", entry.name()).isGreaterThan(0L);
      }
    }

    /**
     * The size advertised to the follower before the first body byte (issue #7037) has to describe the bytes the ship
     * is about to send, and on the window path those are the t0 sealed set's - not a fresh listing's. Asserted as an
     * exact total so a sealed store silently dropped from either side of the comparison shows up.
     */
    // Regression for #7671: the announced size counts the sealed set the ship will stream
    @Test
    void theAnnouncedSizeCountsTheSealedSetTheShipWillStream() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;

        try (final PageSnapshot snapshot = db.getPageManager().openSnapshot(db)) {
          final List<ListedSealedStore> sealedFiles = ListedSealedStore.listOrNull(new File(db.getDatabasePath()));
          assertThat(sealedFiles).isNotEmpty();

          final long sealedBytes = sealedFiles.stream().mapToLong(store -> store.file().length()).sum();
          final long windowBytes = snapshot.getFiles().stream().mapToLong(PageSnapshot.SnapshotFile::size).sum();
          final long configBytes = snapshot.getConfigurationFiles().stream()
              .mapToLong(PageSnapshot.SnapshotConfigFile::size).sum();

          assertThat(SnapshotHttpHandler.estimateUncompressedBytes(db, snapshot, sealedFiles))
              .as("the announced size must count the sealed stores this archive carries, plus the 8-byte marker")
              .isEqualTo(windowBytes + configBytes + sealedBytes + Long.BYTES);
        }
      }
    }

    /**
     * A directory the ship cannot list is not a database with no sealed stores, and #7671's invariant does not
     * survive the two being confused: {@code TimeSeriesSealedStore.listSealedFiles} maps an unreadable directory to
     * an EMPTY array, so a transient listing failure would have produced an archive whose {@code schema.json}
     * declares a TIMESERIES type with no sealed-store entry beside it - the same hole a {@code DROP TYPE} race used
     * to open, reached without any DDL at all (code review on PR #7708).
     */
    // Regression for #7671: a directory that cannot be listed fails the ship instead of reading as no sealed stores
    @Test
    void aDirectoryThatCannotBeListedFailsTheShipInsteadOfReadingAsNoSealedStores() {
      assertThatThrownBy(() -> SnapshotHttpHandler.listSealedStoresOrFail(
          new File(DATABASE_PATH, "a-directory-that-does-not-exist"), Set.of(), "unlistable-db"))
          .as("an unlistable directory must not be archived as a database that simply has no sealed stores")
          .hasMessageContaining("unlistable-db")
          .hasMessageContaining("TimeSeries sealed stores");
    }

    /**
     * Issue #14339: archiving the configuration off the live files reads {@code schema.json} by its name, and does not list the directory
     * on the way, so a directory that cannot be listed does not fail it: the listing is the sealed stores' business.
     */
    @Test
    void theLiveConfigurationIsArchivedWithoutListingTheDirectory() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final Path directory = Path.of(db.getDatabasePath());
        assumeThat(directory.getFileSystem().supportedFileAttributeViews()).as("POSIX permissions").contains("posix");
        final Set<PosixFilePermission> permissions = Files.getPosixFilePermissions(directory);
        final List<SnapshotManager.ManifestEntry> manifest = new ArrayList<>();
        Files.setPosixFilePermissions(directory, Set.of(PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE));
        try (final ZipOutputStream zip = new ZipOutputStream(new ByteArrayOutputStream())) {
          // root lists the directory whatever its permissions: the fixture does not hold there
          assumeThat(directory.toFile().list()).as("the fixture: the directory cannot be listed").isNull();
          SnapshotHttpHandler.addConfigurationToZip(zip, db, null, manifest);
        } finally {
          Files.setPosixFilePermissions(directory, permissions);
        }

        assertThat(manifest.stream().map(SnapshotManager.ManifestEntry::name)).contains(LocalSchema.SCHEMA_FILE_NAME);
      }
    }

    /**
     * The counterweight to the refusal above, which would otherwise be satisfied by a method that always throws: a
     * directory the ship CAN list answers its sealed stores and nothing else.
     */
    // Regression for #7671: a readable directory still answers its sealed stores
    @Test
    void aReadableDirectoryStillAnswersItsSealedStores() throws Exception {
      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;

        assertThat(SnapshotHttpHandler.captureLive(db, database.getName()).sealedFiles())
            .isNotEmpty()
            .allMatch(file -> file.name().endsWith(TimeSeriesSealedStore.FILE_EXTENSION));
      }
    }

    /**
     * Issue #14339: the sealed file of a dropped type whose deletion failed is still in the directory, but the schema the ship carries
     * no longer names it. Shipped, it would be an orphan on the follower, opened by the next TIMESERIES type created under that name.
     */
    @Test
    void theSealedFileOfADroppedTypeIsNotShipped() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        createDoomed(database);
        final Path sealed = Path.of(db.getDatabasePath(), "Doomed_shard_0" + TimeSeriesSealedStore.FILE_EXTENSION);
        final Path aside = sealed.resolveSibling("aside");
        FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
          FailPoints.disarm(point);
          try {
            Files.move(sealed, aside);
            Files.createDirectory(sealed);
            Files.createFile(sealed.resolve("child"));
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
        });
        try {
          database.getSchema().dropType("Doomed");
        } finally {
          FailPoints.disarmAll();
        }
        Files.delete(sealed.resolve("child"));
        Files.delete(sealed);
        Files.move(aside, sealed);
        assertThat(sealed).as("the leftover the ship must leave out").exists();

        final List<String> atT0 = captureSealedSetAtT0(db, database.getName()).stream().map(ListedSealedStore::name).toList();
        final List<String> live = SnapshotHttpHandler.captureLive(db, database.getName()).sealedFiles().stream()
            .map(ListedSealedStore::name).toList();
        for (final List<String> names : List.of(atT0, live)) {
          assertThat(names).as("the scan still reaches the sealed store of a live type").contains(TYPE + "_shard_0.ts.sealed");
          assertThat(names).doesNotContain(sealed.getFileName().toString());
        }
      }
    }

    /**
     * Issue #14339: the window captures schema.json first. A drop still queued then is published by a save before the sealed stores are
     * listed: the shipped schema names the type, so its sealed file must be shipped too. The drops to leave out are the ones published
     * before the window.
     */
    @Test
    void aDropPublishedAfterTheWindowOpenedKeepsItsSealedFileInTheShip() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        createDoomed(database);
        FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.THROW);
        try {
          database.getSchema().dropType("Doomed");
        } catch (final FailPoints.FailPointException expected) {
          // The drop stands in memory, queued, and schema.json still names the type
        } finally {
          FailPoints.disarmAll();
        }
        final AtomicBoolean saved = new AtomicBoolean();
        SnapshotHttpHandler.afterWindowOpenedForTesting = () -> {
          try {
            db.getSchema().getEmbedded().saveConfigurationOrThrow();
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
          saved.set(true);
        };
        final List<String> names;
        try {
          names = captureSealedSetAtT0(db, database.getName()).stream().map(ListedSealedStore::name).toList();
        } finally {
          SnapshotHttpHandler.afterWindowOpenedForTesting = null;
        }

        assertThat(saved).as("the save ran between the window and the listing").isTrue();
        assertThat(db.getSchema().getEmbedded().getPublishedDropPaths()).as("the save published the drop")
            .contains(Path.of(db.getDatabasePath(), "Doomed_shard_0.ts.sealed").toAbsolutePath().normalize());
        assertThat(names).contains(TYPE + "_shard_0.ts.sealed", "Doomed_shard_0.ts.sealed");
      }
    }

    /**
     * Issue #14339, the other side: the drop is published right before the window takes schema.json. The shipped schema no longer names
     * the type, so its sealed file is left out as if the drop had been published long before.
     */
    @Test
    void aDropPublishedRightBeforeTheWindowLeavesOutItsSealedFile() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabaseWithSealedStore()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        createDoomed(database);
        FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.THROW);
        try {
          database.getSchema().dropType("Doomed");
        } catch (final FailPoints.FailPointException expected) {
          // The drop stands in memory, queued, and schema.json still names the type
        } finally {
          FailPoints.disarmAll();
        }
        final AtomicBoolean saved = new AtomicBoolean();
        SnapshotHttpHandler.beforeWindowOpenedForTesting = () -> {
          try {
            db.getSchema().getEmbedded().saveConfigurationOrThrow();
          } catch (final IOException e) {
            throw new UncheckedIOException(e);
          }
          saved.set(true);
        };
        final List<String> names;
        try {
          names = captureSealedSetAtT0(db, database.getName()).stream().map(ListedSealedStore::name).toList();
        } finally {
          SnapshotHttpHandler.beforeWindowOpenedForTesting = null;
        }

        assertThat(saved).as("the save ran right before the window").isTrue();
        assertThat(Path.of(db.getDatabasePath(), "Doomed_shard_0.ts.sealed")).as("the leftover the ship must leave out").exists();
        assertThat(names).as("the scan still reaches the sealed store of a live type").contains(TYPE + "_shard_0.ts.sealed");
        assertThat(names).doesNotContain("Doomed_shard_0.ts.sealed");
      }
    }

    private void createDoomed(final Database database) throws Exception {
      database.command("sql", "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1");
      database.transaction(() -> {
        for (int i = 0; i < 100; i++)
          database.command("sql", "INSERT INTO Doomed SET ts = ?, host = ?, value = ?", BASE_TS + i, "h", (double) i).close();
      });
      ((LocalTimeSeriesType) database.getSchema().getType("Doomed")).getEngine().compactAll();
    }

    /**
     * Opens a window exactly as the ship does, takes the sealed set it captured, and closes the window again - so the
     * assertions above are about the set the ship WOULD have streamed rather than about a listing the test made up.
     */
    private static List<ListedSealedStore> captureSealedSetAtT0(final DatabaseInternal db, final String databaseName) {
      final AtomicReference<List<ListedSealedStore>> captured = new AtomicReference<>();
      SnapshotHttpHandler.streamThroughPointInTimeImage(db, databaseName, null, (image, pause) -> {
        assertThat(image).as("the fixture must have taken the window path").isNotNull();
        captured.set(image.sealedFiles());
      });
      assertThat(captured.get()).isNotNull();
      return captured.get();
    }

    private static void archiveSealedStores(final List<ListedSealedStore> sealedFiles,
        final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
      try (final ZipOutputStream zipOut = new ZipOutputStream(new ByteArrayOutputStream())) {
        SnapshotHttpHandler.addSealedStoresToZip(zipOut, sealedFiles, manifest);
      }
    }

    /**
     * The caller's try-with-resources only owns a database this method RETURNED, so a failure after
     * {@code create()} would leave one open in {@code DatabaseFactory.ACTIVE_INSTANCES} while {@link #clean()}
     * deletes its path - and the next test fails in {@code create()} with "Found active instance of database ...
     * already in use", blaming itself for a fixture that broke somewhere else (CodeRabbit on PR #7708).
     */
    private Database createDatabaseWithSealedStore() throws Exception {
      final Database database = new DatabaseFactory(DATABASE_PATH).create();
      try {
        database.command("sql",
            "CREATE TIMESERIES TYPE " + TYPE + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1");

        final long[] timestamps = new long[SAMPLES];
        final Object[] hosts = new Object[SAMPLES];
        final Object[] values = new Object[SAMPLES];
        for (int i = 0; i < SAMPLES; i++) {
          timestamps[i] = BASE_TS + i * 1_000L;
          hosts[i] = "host_" + (i % 4);
          values[i] = (double) i;
        }
        final var engine = ((LocalTimeSeriesType) database.getSchema().getType(TYPE)).getEngine();
        engine.appendBatch(timestamps, new Object[][] { hosts, values });
        engine.compactAll();

        ((DatabaseInternal) database).getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
        return database;
      } catch (final Throwable t) {
        database.close();
        throw t;
      }
    }
  }

  /**
   * Issue #8738: the HA verify and the snapshot ship list the TimeSeries sealed stores at their window's t0 and read
   * them later by PATH. A TimeSeries type dropped and recreated under the same name in between leaves the listed path
   * naming the NEW {@code .ts.sealed}, which read cleanly and was reported as covered (verify) or shipped as the t0 store
   * (snapshot). Each listed store now carries the identity its file had at t0, and a read that finds a different file
   * is reported as not covered, or fails the ship.
   *
   * @see ListedSealedStore
   */
  @Nested
  class ReplacedAfterT0 {
    private static final String DATABASE_PATH = "target/databases/sealed-store-replaced-after-t0-8738";
    private static final String TS_TYPE       = "Reading";
    private static final String TS_DDL        =
        "CREATE TIMESERIES TYPE " + TS_TYPE + " TIMESTAMP ts TAGS (host STRING) FIELDS (value DOUBLE) SHARDS 1";
    private static final long   BASE_TS       = 1_700_000_000_000L;
    private static final int    SAMPLES       = 5_000;
    /** Budget for something expected to happen. Generous: a wider bound cannot turn a passing run red. */
    private static final long   WAIT_MS       = 30_000L;

    private final PostVerifyDatabaseHandler handler = new PostVerifyDatabaseHandler(null, null);

    @BeforeEach
    void clean() {
      PostVerifyDatabaseHandler.whileChecksummingForTesting = null;
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.reset();
      FileUtils.deleteRecursively(new File(DATABASE_PATH));
    }

    @AfterEach
    void tearDown() {
      handler.close();
      clean();
    }

    // ------------------------------------------------------------------------------------------------- VERIFY

    /**
     * The reported case on the verify: the type is dropped and recreated under the same name while the verify CRCs its
     * window. The listed path then names the recreated store, which must not be reported as covered.
     */
    // Regression for #8738: verify reports a type dropped and recreated after t0 as not covered
    @Test
    void verifyReportsATypeDroppedAndRecreatedAfterT0AsNotCovered() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final Set<String> sealedAtT0 = sealedFileNames(db);
        assertThat(sealedAtT0).as("the fixture must have sealed something, or this proves nothing").isNotEmpty();

        final AtomicReference<Set<String>> sealedAfterRecreate = new AtomicReference<>();
        final AtomicReference<Throwable> ddlFailure = new AtomicReference<>();
        final AtomicBoolean ddlCompleted = new AtomicBoolean();
        PostVerifyDatabaseHandler.whileChecksummingForTesting = snapshot -> {
          // ON ANOTHER THREAD, SO A REGRESSION THAT PUTS THE READ LOCK BACK FAILS THIS TEST INSTEAD OF HANGING IT
          final Thread ddl = new Thread(() -> {
            try {
              database.command("sql", "DROP TYPE " + TS_TYPE);
              database.command("sql", TS_DDL);
              sealedAfterRecreate.set(sealedFileNames(db));
            } catch (final Throwable t) {
              ddlFailure.compareAndSet(null, t);
            }
          }, "issue8738-drop-recreate");
          ddl.setDaemon(true);
          ddl.start();
          ddlCompleted.set(joined(ddl, WAIT_MS));
        };

        final JSONObject checksums = new JSONObject();
        final boolean covered = handler.computeLocalChecksums(db, checksums, new JSONArray());

        assertThat(ddlFailure.get()).isNull();
        assertThat(ddlCompleted.get()).as("the drop and recreate must have run inside the verify").isTrue();
        assertThat(sealedAfterRecreate.get())
            .as("the recreated type must own a sealed store under a name listed at t0, or this proves nothing")
            .containsAnyElementsOf(sealedAtT0);

        assertThat(covered)
            .as("a sealed store whose path names a different file than at t0 must make the answer report incomplete "
                + "coverage, not a silent 'covered'")
            .isFalse();
        assertThat(checksums.keySet())
            .as("and the recreated store's checksum must not be passed off as the t0 one")
            .doesNotContainAnyElementsOf(sealedAtT0);
      }
    }

    /**
     * The identity, not the size or the content, is what is compared: a byte-identical copy with the same size and the
     * same last-modified time, renamed over the listed path, is still a different file than the one listed.
     */
    // Regression for #8738: verify reports a same size same timestamp replacement as not covered
    @Test
    void verifyReportsASameSizeSameTimestampReplacementAsNotCovered() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final File[] sealed = TimeSeriesSealedStore.listSealedFiles(new File(db.getDatabasePath()));
        assertThat(sealed).isNotEmpty();

        final AtomicReference<IOException> replaceFailure = new AtomicReference<>();
        PostVerifyDatabaseHandler.whileChecksummingForTesting = snapshot -> {
          try {
            replaceWithIdenticalCopy(sealed[0]);
          } catch (final IOException e) {
            replaceFailure.set(e);
          }
        };

        final JSONObject checksums = new JSONObject();
        final boolean covered = handler.computeLocalChecksums(db, checksums, new JSONArray());

        assertThat(replaceFailure.get()).isNull();
        assertThat(covered).isFalse();
        assertThat(checksums.keySet()).doesNotContain(sealed[0].getName());
      }
    }

    /**
     * The time-only path: the SAME file - same inode, same size, same bytes - touched after t0. Nothing but the
     * last-modified time moved, and that alone must make the read report the store as not what was listed, because an
     * in-place rewrite between the listing and the read looks exactly like this from the outside.
     */
    // Regression for #8738: verify reports a store touched in place after t0 as not covered
    @Test
    void verifyReportsAStoreTouchedInPlaceAfterT0AsNotCovered() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final File[] sealed = TimeSeriesSealedStore.listSealedFiles(new File(db.getDatabasePath()));
        assertThat(sealed).isNotEmpty();
        final Object fileKeyAtT0 = Files.readAttributes(sealed[0].toPath(), BasicFileAttributes.class).fileKey();

        final AtomicReference<IOException> touchFailure = new AtomicReference<>();
        PostVerifyDatabaseHandler.whileChecksummingForTesting = snapshot -> {
          try {
            final FileTime mtime = Files.getLastModifiedTime(sealed[0].toPath());
            Files.setLastModifiedTime(sealed[0].toPath(), FileTime.fromMillis(mtime.toMillis() + 60_000L));
          } catch (final IOException e) {
            touchFailure.set(e);
          }
        };

        final JSONObject checksums = new JSONObject();
        final boolean covered = handler.computeLocalChecksums(db, checksums, new JSONArray());

        assertThat(touchFailure.get()).isNull();
        assertThat(Files.readAttributes(sealed[0].toPath(), BasicFileAttributes.class).fileKey())
            .as("the touch must have left the same file in place, or this is not the time-only path").isEqualTo(fileKeyAtT0);
        assertThat(covered).isFalse();
        assertThat(checksums.keySet()).doesNotContain(sealed[0].getName());
      }
    }

    /** The counterweight: with nothing replaced, the same verify still reports full coverage of the same stores. */
    // Regression for #8738: verify of an undisturbed database still covers every sealed store
    @Test
    void verifyOfAnUndisturbedDatabaseStillCoversEverySealedStore() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final Set<String> sealedAtT0 = sealedFileNames(db);
        assertThat(sealedAtT0).isNotEmpty();

        final JSONObject checksums = new JSONObject();
        assertThat(handler.computeLocalChecksums(db, checksums, new JSONArray())).isTrue();
        assertThat(checksums.keySet()).containsAll(sealedAtT0);
      }
    }

    // ------------------------------------------------------------------------------------------------- SNAPSHOT SHIP

    /**
     * The reported case on the snapshot ship: the t0 {@code schema.json} and page files go out with the sealed store of
     * a type recreated after t0. That archive describes no state the leader ever had, so the ship must fail (and the
     * follower retry) rather than certify it.
     */
    // Regression for #8738: ship fails when a type was dropped and recreated after t0
    @Test
    void shipFailsWhenATypeWasDroppedAndRecreatedAfterT0() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final List<ListedSealedStore> sealedAtT0 = captureSealedSetAtT0(db, database.getName());
        assertThat(sealedAtT0).isNotEmpty();

        database.command("sql", "DROP TYPE " + TS_TYPE);
        database.command("sql", TS_DDL);
        assertThat(sealedAtT0.get(0).file())
            .as("the recreated type must own a sealed store under the listed name, or this proves nothing").exists();

        final List<SnapshotManager.ManifestEntry> manifest = new ArrayList<>();
        assertThatThrownBy(() -> archiveSealedStores(sealedAtT0, manifest))
            .isInstanceOf(ListedSealedStore.ChangedException.class)
            .hasMessageContaining(sealedAtT0.get(0).name())
            .hasMessageContaining("not the file that was listed");

        assertThat(manifest)
            .as("nothing may be recorded for it, so the completeness manifest cannot certify it")
            .noneMatch(entry -> entry.name().equals(sealedAtT0.get(0).name()));
      }
    }

    /** The ship's twin of the identity-only case above. */
    // Regression for #8738: ship fails on a same size same timestamp replacement
    @Test
    void shipFailsOnASameSizeSameTimestampReplacement() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        final List<ListedSealedStore> sealedAtT0 = captureSealedSetAtT0(db, database.getName());
        assertThat(sealedAtT0).isNotEmpty();

        replaceWithIdenticalCopy(sealedAtT0.get(0).file());

        assertThatThrownBy(() -> archiveSealedStores(sealedAtT0, new ArrayList<>()))
            .isInstanceOf(ListedSealedStore.ChangedException.class)
            .hasMessageContaining(sealedAtT0.get(0).name());
      }
    }

    /**
     * The size announced to the follower's space check (#7037) is the t0 size, which is the only size a sealed entry can
     * ship with now that a store whose size moved fails the ship.
     */
    // Regression for #8738: the announced size is the t0 size of the sealed stores
    @Test
    void theAnnouncedSizeIsTheT0SizeOfTheSealedStores() throws Exception {
      GlobalConfiguration.PAGE_SNAPSHOT_ENABLED.setValue(true);

      try (final Database database = createDatabase()) {
        final DatabaseInternal db = (DatabaseInternal) database;
        try (final PageSnapshot snapshot = db.getPageManager().openSnapshot(db)) {
          final List<ListedSealedStore> sealedAtT0 = ListedSealedStore.listOrNull(new File(db.getDatabasePath()));
          assertThat(sealedAtT0).isNotEmpty();
          final long t0SealedBytes = sealedAtT0.stream().mapToLong(store -> store.file().length()).sum();
          final long withoutSealed = SnapshotHttpHandler.estimateUncompressedBytes(db, snapshot, List.of());

          database.command("sql", "DROP TYPE " + TS_TYPE);
          database.command("sql", TS_DDL);
          assertThat(sealedAtT0.stream().mapToLong(store -> store.file().length()).sum())
              .as("the recreated store must differ in size, or this proves nothing").isNotEqualTo(t0SealedBytes);

          assertThat(SnapshotHttpHandler.estimateUncompressedBytes(db, snapshot, sealedAtT0))
              .isEqualTo(withoutSealed + t0SealedBytes);
        }
      }
    }

    // ------------------------------------------------------------------------------------------------- IDENTITY

    /**
     * A store whose identity could not be captured when it was listed is never trusted unchecked: its read is refused,
     * rather than the missing identity reading as "nothing to compare, so it matches".
     */
    // Regression for #8738: a store listed without an identity is refused
    @Test
    void aStoreListedWithoutAnIdentityIsRefused() throws Exception {
      try (final Database database = createDatabase()) {
        final File[] sealed = TimeSeriesSealedStore.listSealedFiles(new File(((DatabaseInternal) database).getDatabasePath()));
        assertThat(sealed).isNotEmpty();

        final ListedSealedStore unidentified = new ListedSealedStore(sealed[0], null);
        assertThatThrownBy(unidentified::open).isInstanceOf(ListedSealedStore.ChangedException.class);
        assertThatThrownBy(() -> unidentified.verifyUnchanged(-1L)).isInstanceOf(ListedSealedStore.ChangedException.class);
      }
    }

    /**
     * A store that vanished between the directory listing and the identity capture, and is still gone, is reported as
     * GONE rather than as unidentifiable, so the ship keeps its "went away after the snapshot's point in time" wording
     * for it.
     */
    // Regression for #8738: a store that vanished before its identity was taken is reported as gone
    @Test
    void aStoreThatVanishedBeforeItsIdentityWasTakenIsReportedAsGone() throws Exception {
      try (final Database database = createDatabase()) {
        final File missing = new File(((DatabaseInternal) database).getDatabasePath(), "Vanished_shard_0.ts.sealed");
        final ListedSealedStore listed = ListedSealedStore.capture(missing);
        assertThat(listed.identity()).as("nothing to identify, or this proves nothing").isNull();

        assertThatThrownBy(() -> listed.verifyUnchanged(-1L)).isExactlyInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(() -> archiveSealedStores(List.of(listed), new ArrayList<>()))
            .isExactlyInstanceOf(FileNotFoundException.class)
            .hasMessageContaining("Vanished_shard_0.ts.sealed")
            .hasMessageContaining("went away after the snapshot's point in time");
      }
    }

    /** A read that consumed a different byte count than the t0 size is refused even when the attributes match. */
    // Regression for #8738: a read of a different length than at t0 is refused
    @Test
    void aReadOfADifferentLengthThanAtT0IsRefused() throws Exception {
      try (final Database database = createDatabase()) {
        final File[] sealed = TimeSeriesSealedStore.listSealedFiles(new File(((DatabaseInternal) database).getDatabasePath()));
        final ListedSealedStore listed = ListedSealedStore.capture(sealed[0]);

        listed.verifyUnchanged(listed.size());
        assertThatThrownBy(() -> listed.verifyUnchanged(listed.size() - 1))
            .isInstanceOf(ListedSealedStore.ChangedException.class);
      }
    }

    // ------------------------------------------------------------------------------------------------- HELPERS

    /**
     * Replaces {@code file} with a byte-identical copy carrying the same last-modified time, through an atomic rename:
     * the same size, the same content, the same mtime, a different file.
     */
    private static void replaceWithIdenticalCopy(final File file) throws IOException {
      final FileTime lastModified = Files.getLastModifiedTime(file.toPath());
      final File copy = new File(file.getParentFile(), file.getName() + ".copy-8738");
      Files.copy(file.toPath(), copy.toPath(), StandardCopyOption.REPLACE_EXISTING);
      Files.setLastModifiedTime(copy.toPath(), lastModified);
      Files.move(copy.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static List<ListedSealedStore> captureSealedSetAtT0(final DatabaseInternal db, final String databaseName) {
      final AtomicReference<List<ListedSealedStore>> captured = new AtomicReference<>();
      SnapshotHttpHandler.streamThroughPointInTimeImage(db, databaseName, null, (image, pause) -> {
        assertThat(image).as("the fixture must have taken the window path").isNotNull();
        captured.set(image.sealedFiles());
      });
      assertThat(captured.get()).isNotNull();
      return captured.get();
    }

    private static void archiveSealedStores(final List<ListedSealedStore> sealedFiles,
        final List<SnapshotManager.ManifestEntry> manifest) throws Exception {
      try (final ZipOutputStream zipOut = new ZipOutputStream(new ByteArrayOutputStream())) {
        SnapshotHttpHandler.addSealedStoresToZip(zipOut, sealedFiles, manifest);
      }
    }

    private static boolean joined(final Thread thread, final long millis) {
      try {
        thread.join(millis);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      return !thread.isAlive();
    }

    private static Set<String> sealedFileNames(final DatabaseInternal db) {
      final Set<String> names = new HashSet<>();
      for (final File file : TimeSeriesSealedStore.listSealedFiles(new File(db.getDatabasePath())))
        names.add(file.getName());
      return names;
    }

    private Database createDatabase() throws Exception {
      final Database database = new DatabaseFactory(DATABASE_PATH).create();
      try {
        database.command("sql", TS_DDL);
        final long[] timestamps = new long[SAMPLES];
        final Object[] hosts = new Object[SAMPLES];
        final Object[] values = new Object[SAMPLES];
        for (int i = 0; i < SAMPLES; i++) {
          timestamps[i] = BASE_TS + i * 1_000L;
          hosts[i] = "host_" + (i % 4);
          values[i] = (double) i;
        }
        final var engine = ((LocalTimeSeriesType) database.getSchema().getType(TS_TYPE)).getEngine();
        engine.appendBatch(timestamps, new Object[][] { hosts, values });
        engine.compactAll();

        ((DatabaseInternal) database).getPageManager().waitAllPagesOfDatabaseAreFlushed(database);
        return database;
      } catch (final Throwable t) {
        database.close();
        throw t;
      }
    }
  }
}
