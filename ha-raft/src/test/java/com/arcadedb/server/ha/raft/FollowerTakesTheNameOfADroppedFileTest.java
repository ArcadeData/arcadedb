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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.CrashImages;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.server.ha.raft.RaftLogEntryCodec.TsSealedBlob;
import com.arcadedb.server.ha.raft.RaftLogEntryCodec.TsSealedChunk;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14339: a node that dropped a TIMESERIES type while it was the leader, and could not finish the deletion of its sealed files,
 * still lists them in its manifest of dropped files, which the next open deletes. As a follower it then applies an entry that puts a
 * sealed file under one of those names. It cannot refuse it, so the name has to leave the manifest first, or a restart loses the samples.
 */
class FollowerTakesTheNameOfADroppedFileTest {
  private static final String SEALED = "Doomed_shard_0.ts.sealed";
  private static final String CREATE = "CREATE TIMESERIES TYPE %s TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 1";

  @TempDir
  Path dir;

  private DatabaseFactory  factory;
  private DatabaseInternal database;

  @BeforeEach
  void open() {
    factory = new DatabaseFactory(dir.resolve("db").toString());
    database = (DatabaseInternal) factory.create();
    create(database, "Doomed", 50);
  }

  @AfterEach
  void close() {
    FailPoints.disarmAll();
    if (database.isOpen())
      database.drop();
    factory.close();
    CrashImages.deleteAll();
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aReplicatedRenameKeepsTheSealedFileItMoves(final boolean deletionFailed) throws Exception {
    create(database, "Other", 20);
    final byte[] samples = Files.readAllBytes(sealed("Other"));
    final Map<Integer, String> renames = renamesOfOther();
    if (deletionFailed)
      dropDoomedLeavingItsSealedFile();
    else
      dropDoomedLeavingItsNameInTheManifest();
    assertThat(manifestOf(databasePath())).contains(SEALED);

    SchemaEntryApplier.renameFiles(database, renames);

    assertTheNextOpenKeepsTheRenamedFile(samples);
  }

  /**
   * A leader deposed in the middle of a DROP TYPE: the drop is queued here and no schema on disk published it. The cluster committed a
   * rename onto the name, so its schema no longer has the dropped type there and the leftover is dead data: the renamed type must take
   * the name with its own samples, never fail on the leftover or read it.
   */
  @Test
  void aReplicatedRenameOntoTheNameOfADropOnlyQueuedHereReplacesTheLeftover() throws Exception {
    create(database, "Other", 20);
    final byte[] samples = Files.readAllBytes(sealed("Other"));
    final byte[] dropped = Files.readAllBytes(sealed("Doomed"));
    assertThat(samples).isNotEqualTo(dropped);
    final Map<Integer, String> renames = renamesOfOther();
    dropDoomedWithoutPublishingTheDrop();
    assertThat(database.getFileManager().isPendingDrop(sealed("Doomed"))).isTrue();
    assertThat(sealed("Doomed")).hasBinaryContent(dropped);
    assertThat(manifestOf(databasePath())).doesNotContain(SEALED);

    SchemaEntryApplier.renameFiles(database, renames);

    assertThat(sealed("Doomed")).hasBinaryContent(samples);
    assertThat(database.getFileManager().isPendingDrop(sealed("Doomed"))).isFalse();
    assertThat(count(database, "Other")).isEqualTo(20);
    // The schema on disk still has the dropped type until a save publishes the drop, as the load of the entry does
    database.getSchema().createDocumentType("Published");
    assertThat(sealed("Doomed")).hasBinaryContent(samples);
    assertTheNextOpenKeeps(samples);
  }

  /** Nothing moves when the name cannot leave the manifest: the apply fails, as for any other I/O error. */
  @Test
  void aReplicatedRenameFailsWhenTheManifestCanNeitherBeWrittenNorRemoved() throws Exception {
    create(database, "Other", 20);
    final byte[] samples = Files.readAllBytes(sealed("Other"));
    final Map<Integer, String> renames = renamesOfOther();
    dropDoomedLeavingItsNameInTheManifest();
    block(manifest());

    assertThatThrownBy(() -> SchemaEntryApplier.renameFiles(database, renames)).isInstanceOf(IOException.class);

    assertThat(sealed("Other")).hasBinaryContent(samples);
    assertThat(sealed("Doomed")).doesNotExist();
    assertThat(count(database, "Other")).isEqualTo(20);

    unblock(manifest());
    SchemaEntryApplier.renameFiles(database, renames);
    assertTheNextOpenKeepsTheRenamedFile(samples);
  }

  /** A leaked file is better than a lost one: without the manifest the next open deletes nothing. */
  @Test
  void aManifestThatCannotBeWrittenAgainIsRemoved() throws Exception {
    create(database, "Other", 20);
    final byte[] samples = Files.readAllBytes(sealed("Other"));
    final Map<Integer, String> renames = renamesOfOther();
    dropDoomedLeavingItsNameInTheManifest();
    final Path manifest = manifest();
    final AtomicBoolean refused = new AtomicBoolean();

    // The unit tests run without it, and the hook is on it
    final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = path -> {
      if (path.equals(manifest)) {
        refused.set(true);
        FollowerTakesTheNameOfADroppedFileTest.<RuntimeException>sneakyThrow(new IOException("No space left on device"));
      }
    };
    try {
      SchemaEntryApplier.renameFiles(database, renames);
    } finally {
      FileUtils.TEST_FILE_SYNC_HOOK = null;
      GlobalConfiguration.FILE_SYNC.setValue(fileSync);
    }

    assertThat(refused).isTrue();
    assertThat(manifest).doesNotExist();
    assertTheNextOpenKeepsTheRenamedFile(samples);
  }

  /** The leader created the type again: the follower finds its own leftover where the engine of the new type opens its file. */
  @Test
  void aReplicatedCreationDoesNotOpenTheLeftoverAndKeepsTheFileItCreates() throws Exception {
    dropDoomedLeavingItsSealedFile();
    final Path leader = leaderThatCreatedDoomedAgain();

    applySchemaOf(leader);

    final LocalTimeSeriesType type = (LocalTimeSeriesType) database.getSchema().getType("Doomed");
    assertThat(type.isEngineAvailable()).as(type.getEngineUnavailableReason()).isTrue();
    assertThat(count(database, "Doomed")).isEqualTo(30);
    type.getEngine().compactAll();
    assertTheNextOpenKeeps(Files.readAllBytes(sealed("Doomed")));
  }

  /** The leftover could not be deleted when the type was created here, so its engine is missing until the leader ships the file. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aSealedFileShippedByTheLeaderIsKept(final boolean inSlices) throws Exception {
    dropDoomedLeavingItsSealedFile();
    final Path leader = leaderThatCreatedDoomedAgain();
    final byte[] shipped;
    try (final DatabaseFactory leaderFactory = new DatabaseFactory(leader.toString()); final Database leaderDb = leaderFactory.open()) {
      ((LocalTimeSeriesType) leaderDb.getSchema().getType("Doomed")).getEngine().compactAll();
      shipped = Files.readAllBytes(leader.resolve(SEALED));
    }
    block(sealed("Doomed"));
    applySchemaOf(leader);
    final LocalTimeSeriesType type = (LocalTimeSeriesType) database.getSchema().getType("Doomed");
    assertThat(type.isEngineAvailable()).isFalse();
    unblock(sealed("Doomed"));
    assertThat(manifestOf(databasePath())).contains(SEALED);

    if (inSlices) {
      final CRC32 crc = new CRC32();
      crc.update(shipped);
      new ArcadeStateMachine().applySealedChunks(database,
          List.of(new TsSealedChunk("Doomed", 0, SEALED, shipped.length, crc.getValue(), 0L, shipped, true)));
    } else
      new ArcadeStateMachine().applySealedBlobs(database, List.of(new TsSealedBlob("Doomed", 0, SEALED, shipped)));

    assertThat(type.isEngineAvailable()).isTrue();
    assertTheNextOpenKeeps(shipped);
  }

  /** The image is what a crash leaves before anything else saves the schema. */
  private void assertTheNextOpenKeeps(final byte[] samples) throws IOException {
    assertTheNextOpenKeeps(samples, SEALED);
  }

  /**
   * As {@link #assertTheNextOpenKeeps(byte[])}, for a file a rename moved under the name with no schema saved since: the schema on disk
   * still names the type {@code Other}, and the open brings the file back under that name, with its samples (issue #15775).
   */
  private void assertTheNextOpenKeepsTheRenamedFile(final byte[] samples) throws IOException {
    assertTheNextOpenKeeps(samples, "Other_shard_0.ts.sealed");
  }

  private void assertTheNextOpenKeeps(final byte[] samples, final String sealedAfterTheOpen) throws IOException {
    final Path image = CrashImages.now(database);
    final String manifest = manifestOf(image);
    assertThat(image.resolve(SEALED)).hasBinaryContent(samples);
    CrashImages.describe(image);
    assertThat(image.resolve(sealedAfterTheOpen)).hasBinaryContent(samples);
    assertThat(manifest).doesNotContain(SEALED);

    // And the saves and the deletions that follow do not reach it either
    database.getSchema().createDocumentType("Another");
    assertThat(sealed("Doomed")).hasBinaryContent(samples);
    assertThat(manifestOf(databasePath())).doesNotContain(SEALED);
  }

  private Map<Integer, String> renamesOfOther() {
    final TimeSeriesEngine engine = ((LocalTimeSeriesType) database.getSchema().getType("Other")).getEngine();
    final Map<Integer, String> renames = new LinkedHashMap<>();
    renames.put(engine.getShard(0).getMutableBucket().getFileId(), "Doomed_shard_0");
    renames.put(engine.getTagDictionary().getFileId(), "Doomed_tags");
    return renames;
  }

  /** The deletion fails, and what made it fail is over by the time the node applies entries. */
  private void dropDoomedLeavingItsSealedFile() {
    whenPublished(() -> block(sealed("Doomed")));
    database.getSchema().dropType("Doomed");
    unblock(sealed("Doomed"));
  }

  /** The save that would publish the drop fails before it lists anything, so the files of the type stay queued and on disk. */
  private void dropDoomedWithoutPublishingTheDrop() {
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.THROW);
    try {
      database.getSchema().dropType("Doomed");
    } catch (final FailPoints.FailPointException expected) {
      // The drop stands in memory, as on a leader deposed before its save
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(database.getSchema().existsType("Doomed")).isFalse();
  }

  /** A backup keeps the component files, so the manifest has to be written again without the sealed one, and that fails. */
  private void dropDoomedLeavingItsNameInTheManifest() {
    try (final PageSnapshot window = database.getPageManager().openSnapshot(database)) {
      whenPublished(() -> block(manifest()));
      database.getSchema().dropType("Doomed");
      unblock(manifest());
    }
    assertThat(sealed("Doomed")).doesNotExist();
  }

  /** A copy of this database where the drop left nothing, with a new type of the same name holding 30 samples. */
  private Path leaderThatCreatedDoomedAgain() throws IOException {
    final Path leader = CrashImages.now(database);
    try (final DatabaseFactory leaderFactory = new DatabaseFactory(leader.toString()); final Database leaderDb = leaderFactory.open()) {
      assertThat(leader.resolve(SEALED)).doesNotExist();
      leaderDb.command("sql", CREATE.formatted("Doomed")).close();
      insert(leaderDb, "Doomed", 30);
    }
    return leader;
  }

  /** What the apply of the entry does, in its order: the files with their pages, the schema, the load. */
  private void applySchemaOf(final Path leader) throws IOException {
    for (final String name : CrashImages.files(leader))
      if (name.startsWith("Doomed") && !name.equals(SEALED)) {
        final Path target = databasePath().resolve(name);
        final String[] parts = name.split("\\.");
        Files.write(target, Files.readAllBytes(leader.resolve(name)));
        database.getFileManager().getOrCreateFile(Integer.parseInt(parts[1]), target.toString());
      }
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    schema.update(LocalSchema.parseSchemaJSON(Files.readString(leader.resolve(LocalSchema.SCHEMA_FILE_NAME))));
    schema.load(ComponentFile.MODE.READ_WRITE, true);
  }

  private static void create(final Database db, final String typeName, final int samples) {
    db.command("sql", CREATE.formatted(typeName)).close();
    insert(db, typeName, samples);
    try {
      ((LocalTimeSeriesType) db.getSchema().getType(typeName)).getEngine().compactAll();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static void insert(final Database db, final String typeName, final int samples) {
    db.transaction(() -> {
      for (int i = 0; i < samples; i++)
        db.command("sql", "INSERT INTO " + typeName + " SET ts = ?, sensor = ?, value = ?", 1_000L * (i + 1), "s" + i % 5, (double) i)
            .close();
    });
  }

  private static long count(final Database db, final String typeName) {
    try (final ResultSet rs = db.query("sql", "SELECT count() AS c FROM " + typeName)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private static void whenPublished(final Runnable action) {
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
      FailPoints.disarm(point);
      action.run();
    });
  }

  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void sneakyThrow(final Throwable failure) throws T {
    throw (T) failure;
  }

  /** Puts a directory that is not empty in the place of {@code file}: it can be neither deleted nor replaced. */
  private static void block(final Path file) {
    try {
      Files.move(file, file.resolveSibling("aside"));
      Files.createDirectory(file);
      Files.createFile(file.resolve("child"));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void unblock(final Path file) {
    try {
      Files.delete(file.resolve("child"));
      Files.delete(file);
      Files.move(file.resolveSibling("aside"), file);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String manifestOf(final Path directory) throws IOException {
    final Path manifest = directory.resolve(DroppedFilesManifest.FILE_NAME);
    return Files.exists(manifest) ? Files.readString(manifest) : "";
  }

  private Path manifest() {
    return databasePath().resolve(DroppedFilesManifest.FILE_NAME);
  }

  private Path sealed(final String typeName) {
    return databasePath().resolve(typeName + "_shard_0.ts.sealed");
  }

  private Path databasePath() {
    return Path.of(database.getDatabasePath()).toAbsolutePath().normalize();
  }
}
