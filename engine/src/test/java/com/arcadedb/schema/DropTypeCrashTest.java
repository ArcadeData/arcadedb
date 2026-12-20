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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.engine.DroppedFilesManifest.Entry;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/** A process death during a drop leaves the database as it was before the statement or as it is after it (issue #14339). */
class DropTypeCrashTest extends TestHelper {
  private static final String[] EVERY_POINT = { FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.SCHEMA_AFTER_DROP_MANIFEST,
      FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, FailPoints.SCHEMA_AFTER_FILE_DELETED };

  enum Shape {DOCUMENT_WITH_UNIQUE_INDEX, VERTEX_WITH_EDGES, EXTERNAL_PROPERTY, SUPER_AND_SUB_TYPE}

  enum FrameEnd {COMPLETES, CALLBACK_FAILS, SAVE_FAILS}

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    CrashImages.deleteAll();
  }

  @ParameterizedTest
  @EnumSource(Shape.class)
  void everyImageOfADropIsTheStateBeforeOrAfter(final Shape shape) {
    create(shape);
    assertEveryImageIsBeforeOrAfter(() -> database.getSchema().dropType("Doomed"));
    assertThat(database.getSchema().existsType("Doomed")).isFalse();

    // Its edges link to vertices that are gone, as after any drop of a vertex type: not what the integrity check is here for
    if (shape == Shape.VERTEX_WITH_EDGES)
      database.getSchema().dropType("Link");
  }

  @Test
  void dropBucketDropIndexAndDropMaterializedViewAreTheStateBeforeOrAfter() {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    database.getSchema().createBucket("Loose");
    database.getSchema().buildMaterializedView().withName("View").withQuery("SELECT id, name FROM Doomed").create();

    assertEveryImageIsBeforeOrAfter(() -> database.getSchema().dropBucket("Loose"));
    assertEveryImageIsBeforeOrAfter(() -> database.getSchema().dropMaterializedView("View"));
    assertEveryImageIsBeforeOrAfter(() -> database.getSchema().dropIndex("Doomed[id]"));
  }

  @Test
  void recordsCommittedRightBeforeAnUnpublishedDropAreAllThere() {
    final int records = 10_000;
    database.getSchema().buildDocumentType().withName("Doomed").withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
    database.getSchema().getType("Doomed").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    database.transaction(() -> insert("Doomed", 0, records));

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().dropType("Doomed"),
        FailPoints.SCHEMA_BEFORE_DROP_MANIFEST);

    assertThat(images).hasSize(1);
    try (final DatabaseFactory imageFactory = new DatabaseFactory(images.getFirst().toString());
        final Database image = imageFactory.open()) {
      assertThat(image.countType("Doomed", false)).isEqualTo(records);
      assertThat(image.getSchema().getIndexByName("Doomed[id]").countEntries()).isEqualTo(records);
      try (final ResultSet check = image.command("sql", "CHECK DATABASE")) {
        assertThat(((Number) check.next().getProperty("totalErrors")).longValue()).isZero();
      }
    }
  }

  /** The pages of a commit without the WAL are in the flush queue only, so nothing else can bring them back. */
  @Test
  void pagesStillInTheFlushQueueAreOnDiskBeforeAnUnpublishedDrop() {
    final int records = 10_000;
    database.getSchema().buildDocumentType().withName("Doomed").withTotalBuckets(2).create();
    database.transaction(() -> {
      ((DatabaseInternal) database).getTransaction().setUseWAL(false);
      // Enough pages to keep the flush thread busy past the start of the drop
      final String payload = "x".repeat(4_000);
      for (int i = 0; i < records; i++)
        database.newDocument("Doomed").set("id", i, "payload", payload).save();
    });

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().dropType("Doomed"),
        FailPoints.SCHEMA_BEFORE_DROP_MANIFEST);

    assertThat(CrashImages.describe(images.getFirst())).contains("records=" + records);
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aDropInsideATransactionIsPublishedByItsOwnStatement(final boolean commit) throws IOException {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);

    database.begin();
    database.command("sql", "DROP TYPE Doomed").close();

    assertDoomedIsGoneFromDisk();

    if (commit)
      database.commit();
    else
      database.rollback();

    assertDoomedIsGoneFromDisk();
    reopenDatabase();
    assertThat(database.getSchema().existsType("Doomed")).isFalse();
    assertDoomedIsGoneFromDisk();
  }

  @Test
  void aDropWhileASnapshotWindowIsOpen() throws IOException {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final DatabaseInternal db = (DatabaseInternal) database;
    final int bucketId = database.getSchema().getType("Doomed").getBuckets(false).getFirst().getFileId();
    final Path bucketFile = Path.of(db.getFileManager().getFile(bucketId).getFilePath());

    final List<Path> images;
    try (final PageSnapshot window = db.getPageManager().openSnapshot(db)) {
      final long checksum = window.calculateChecksum(bucketId);
      database.getSchema().dropType("Doomed");

      assertThat(bucketFile).exists();
      assertThat(manifest()).exists();
      assertThat(window.calculateChecksum(bucketId)).isEqualTo(checksum);
      try (final InputStream in = window.newInputStream(bucketId)) {
        assertThat(in.readAllBytes()).isNotEmpty();
      }

      // A save by a thread without the write lock lists the files under the schema it writes, and deletes nothing
      ((LocalSchema) database.getSchema().getEmbedded()).saveConfiguration();
      assertThat(bucketFile).exists();
      assertThat(listedChecksums(bucketFile)).contains(schemaChecksum());

      images = CrashImages.take(database, () -> database.getSchema().createDocumentType("Other"), EVERY_POINT);
      assertThat(images).hasSizeGreaterThanOrEqualTo(3);
    }
    assertThat(bucketFile).doesNotExist();

    database.getSchema().createDocumentType("Another");

    assertDoomedIsGoneFromDisk();
    for (final Path image : images)
      assertThat(CrashImages.describe(image)).doesNotContain("Doomed").doesNotContain(DroppedFilesManifest.FILE_NAME);
  }

  @Test
  void aFailedSaveKeepsEveryFile() throws IOException {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final String before = CrashImages.describe(CrashImages.now(database));
    final List<String> files = doomedFiles();
    final Path schema = schemaFile();
    final Path aside = schema.resolveSibling("schema.aside");

    // A directory in the place of the file: neither its copy nor its replacement can be written. The statement tries twice
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_MANIFEST, point -> {
      if (Files.isRegularFile(schema))
        move(schema, aside, true);
    });
    try {
      database.getSchema().dropType("Doomed");
    } finally {
      FailPoints.disarmAll();
      Files.delete(schema);
      move(aside, schema, false);
    }

    assertThat(files).isNotEmpty();
    assertThat(doomedFiles()).isEqualTo(files);
    assertThat(CrashImages.describe(CrashImages.now(database))).isEqualTo(before);

    database.getSchema().createDocumentType("Other");

    assertDoomedIsGoneFromDisk();
  }

  /** A save can run without the database write lock while a frame has dropped files its schema does not publish yet. */
  @Test
  void aSaveOfAnotherThreadNeitherDeletesNorListsAnUnpublishedDrop() {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final String before = CrashImages.describe(CrashImages.now(database));
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();

    schema.recordFileChanges(() -> {
      schema.dropIndex("Doomed[id]");
      final List<String> files = doomedFiles();

      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread other = new Thread(schema::saveConfiguration);
      other.setUncaughtExceptionHandler((thread, error) -> failure.set(error));
      other.start();
      other.join();

      assertThat(failure.get()).isNull();
      assertThat(((DatabaseInternal) database).getFileManager().hasPendingDrops()).isTrue();
      assertThat(doomedFiles()).isEqualTo(files);
      assertThat(manifest()).doesNotExist();
      // The schema it would have written does not name the files any more, and nothing would list them
      assertThat(CrashImages.describe(CrashImages.now(database))).isEqualTo(before);
      return null;
    });

    assertThat(((DatabaseInternal) database).getFileManager().hasPendingDrops()).isFalse();
    assertThat(manifest()).doesNotExist();
  }

  /** The swap of a compaction saves the schema without the database lock. Postponed by a frame, it is written by the frame's save. */
  @ParameterizedTest
  @EnumSource(FrameEnd.class)
  void aCompactionSwappedDuringAnUnpublishedDropIsSavedByTheFrame(final FrameEnd end) throws IOException {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    database.getSchema().buildDocumentType().withName("Kept").withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
    // Small pages: a compaction needs two of them in each bucket index, an automatic one ten
    database.getSchema().buildTypeIndex("Kept", new String[] { "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(2_048).create();
    final int records = 800;
    database.transaction(() -> insert("Kept", 0, records));
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final TypeIndex kept = (TypeIndex) schema.getIndexByName("Kept[id]");
    final List<String> oldFiles = keptFiles(kept);
    final Path aside = schemaFile().resolveSibling("schema.aside");

    final Throwable failure = catchThrowable(() -> schema.recordFileChanges(() -> {
      schema.dropIndex("Doomed[id]");

      final AtomicReference<Throwable> compactionFailure = new AtomicReference<>();
      final Thread compaction = new Thread(() -> compactionFailure.set(
          catchThrowable(() -> assertThat(kept.scheduleCompaction() && kept.compact()).isTrue())));
      compaction.start();
      compaction.join();

      assertThat(compactionFailure.get()).isNull();
      assertThat(keptFiles(kept)).doesNotContainAnyElementsOf(oldFiles);
      // A crash here reopens on the old files: named by the schema, and still there
      assertThat(keptFilesInTheSchemaFile()).containsExactlyInAnyOrderElementsOf(oldFiles);
      assertThat(oldFiles).allMatch(old -> CrashImages.files(databasePath()).stream().anyMatch(name -> name.startsWith(old)));

      if (end == FrameEnd.CALLBACK_FAILS)
        throw new IllegalStateException("after the drop");
      if (end == FrameEnd.SAVE_FAILS)
        move(schemaFile(), aside, true);
      return null;
    }));

    if (end == FrameEnd.CALLBACK_FAILS)
      assertThat(failure).hasStackTraceContaining("after the drop");
    else
      assertThat(failure).isNull();

    if (end == FrameEnd.SAVE_FAILS) {
      Files.delete(schemaFile());
      move(aside, schemaFile(), false);
      assertThat(schema.isDirty()).isTrue();
      database.getSchema().createDocumentType("Other");
    }
    assertThat(keptFilesInTheSchemaFile()).containsExactlyInAnyOrderElementsOf(keptFiles(kept));

    // Every bucket index can be compacted again
    assertThat(kept.getIndexesOnBuckets()).allMatch(IndexInternal::scheduleCompaction);

    reopenDatabase();
    final TypeIndex reopened = (TypeIndex) database.getSchema().getIndexByName("Kept[id]");
    assertThat(reopened.isValid()).isTrue();
    assertThat(reopened.countEntries()).isEqualTo(records);
  }

  @Test
  void aFrameThatFailsPublishesWhatItDropped() {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();

    database.begin();
    assertThatThrownBy(() -> schema.recordFileChanges(() -> {
      schema.dropType("Doomed");
      throw new IllegalStateException("after the drop");
    })).hasStackTraceContaining("after the drop");

    assertDoomedIsGoneFromDisk();
    database.rollback();
  }

  @Test
  void aTypeDroppedAndCreatedAgainInABulkChange() {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final String before = CrashImages.describe(CrashImages.now(database));

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().bulkChange(() -> {
      database.getSchema().dropType("Doomed");
      database.getSchema().buildDocumentType().withName("Doomed").withTotalBuckets(2).create();
    }), EVERY_POINT);

    assertThat(images).hasSizeGreaterThan(3);
    for (final Path image : images)
      assertThat(CrashImages.describe(image)).satisfiesAnyOf(description -> assertThat(description).isEqualTo(before),
          description -> assertThat(description).doesNotContain("Doomed"));

    assertThat(manifest()).doesNotExist();
    final String after = CrashImages.describe(CrashImages.now(database));
    assertThat(after).contains("type Doomed").contains("records=0").doesNotContain("index Doomed");
    reopenDatabase();
    assertThat(database.countType("Doomed", false)).isZero();
  }

  @Test
  void aTimeSeriesTypeDroppedAndCreatedAgainInABulkChange() {
    createTimeSeries();
    // Not the sealed files, which the store still deletes by itself
    final List<String> oldFiles = doomedFiles().stream().filter(name -> !name.endsWith(TimeSeriesSealedStore.FILE_EXTENSION)).toList();

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().bulkChange(() -> {
      database.getSchema().dropType("Doomed");
      createTimeSeries();
    }), FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.SCHEMA_AFTER_DROP_PUBLISHED);

    // The first save is the one of the drop alone, made before the new store takes the names of the old one
    assertThat(CrashImages.files(images.getFirst()).stream().filter(name -> name.startsWith("Doomed")).toList())
        .containsExactlyElementsOf(oldFiles);
    assertThat(CrashImages.describe(images.get(1))).doesNotContain("Doomed");
    assertThat(manifest()).doesNotExist();
    assertThat(CrashImages.describe(CrashImages.now(database))).contains("type Doomed LocalTimeSeriesType");
  }

  @Test
  void aDropWhosePagesCannotReachTheDiskIsRefusedAndChangesNothing() throws Exception {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final DatabaseInternal db = (DatabaseInternal) database;

    db.getPageManager().suspendFlushAndExecute(database, () -> {
      database.transaction(() -> insert("Doomed", 1_000, 10));

      assertThatThrownBy(() -> database.getSchema().dropType("Doomed")).isInstanceOf(NeedRetryException.class)
          .hasMessageEndingWith("Nothing was changed");
    });

    assertThat(db.getFileManager().hasPendingDrops()).isFalse();
    assertThat(database.countType("Doomed", false)).isEqualTo(110);
    database.transaction(() -> insert("Doomed", 2_000, 10));
    assertThat(((TypeIndex) database.getSchema().getIndexByName("Doomed[id]")).countEntries()).isEqualTo(120);

    database.getSchema().dropType("Doomed");
    assertDoomedIsGoneFromDisk();
  }

  /** The manifest is the only place that names such a file: the next save must not forget it, and nothing may delete it. */
  @Test
  void aLeftoverTheOpenRefusesToDeleteStaysListedByTheNextSave() throws IOException {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final Path outside = Files.createTempFile(Path.of("target").toAbsolutePath(), "outside", ".bucket").normalize();
    try {
      database.close();
      DroppedFilesManifest.write(databasePath(), List.of(new Entry(outside.toString(), List.of(schemaChecksum()))));
      database = factory.open();

      database.getSchema().createDocumentType("Other");
      assertThat(listedChecksums(outside)).containsExactly(previousSchemaChecksum(), schemaChecksum());

      database.getSchema().dropType("Doomed");
      assertThat(listedChecksums(outside)).contains(schemaChecksum());
      assertThat(outside).exists();

      reopenDatabase();
      assertThat(listedChecksums(outside)).contains(schemaChecksum());
      assertThat(outside).exists();

      Files.delete(outside);
      database.getSchema().createDocumentType("Another");
      assertThat(manifest()).doesNotExist();
    } finally {
      Files.deleteIfExists(outside);
    }
  }

  /** Its recovery deletes every file the marker does not list, and the drop of a queued one may not be published yet. */
  @Test
  void aSortedIndexBuildCountsTheQueuedFilesAsExistingOnes() throws IOException {
    create(Shape.DOCUMENT_WITH_UNIQUE_INDEX);
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final FileManager fileManager = ((DatabaseInternal) database).getFileManager();

    schema.bulkChange(() -> {
      final int droppedId = schema.createBucket("Loose").getFileId();
      schema.dropBucket("Loose");
      assertThat(fileManager.getPendingDropFileIds()).contains(droppedId);

      final SortedIndexBuildRecoveryMarker marker = SortedIndexBuildRecoveryMarker.create((DatabaseInternal) database, "Other",
          List.of("id"), null);
      try (final Stream<Path> files = Files.list(databasePath())) {
        final Path markerPath = files.filter(
            file -> file.getFileName().toString().startsWith(SortedIndexBuildRecoveryMarker.FILE_PREFIX)).findFirst().orElseThrow();
        final JSONArray baseline = new JSONObject(Files.readString(markerPath)).getJSONArray("baselineFileIds");
        assertThat(baseline.toList().stream().map(id -> ((Number) id).intValue()).toList()).contains(droppedId);
      } catch (final IOException e) {
        throw new IllegalStateException(e);
      } finally {
        marker.clear();
      }
    });
  }

  private void assertEveryImageIsBeforeOrAfter(final Runnable statement) {
    final String before = CrashImages.describe(CrashImages.now(database));
    final List<Path> images = CrashImages.take(database, statement, EVERY_POINT);
    final String after = CrashImages.describe(CrashImages.now(database));

    assertThat(after).isNotEqualTo(before).doesNotContain(DroppedFilesManifest.FILE_NAME);
    // Before the manifest, after it, after the save, and after at least one deletion
    assertThat(images).hasSizeGreaterThanOrEqualTo(4);
    for (int i = 0; i < images.size(); i++)
      assertThat(CrashImages.describe(images.get(i))).as("image %d, %s", i, images.get(i)).isEqualTo(i < 2 ? before : after);
  }

  private void create(final Shape shape) {
    final Schema schema = database.getSchema();
    switch (shape) {
    case DOCUMENT_WITH_UNIQUE_INDEX -> {
      schema.buildDocumentType().withName("Doomed").withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
      schema.getType("Doomed").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.transaction(() -> insert("Doomed", 0, 100));
    }
    case VERTEX_WITH_EDGES -> {
      schema.buildVertexType().withName("Doomed").withTotalBuckets(2).create();
      schema.createEdgeType("Link");
      database.transaction(() -> {
        MutableVertex previous = database.newVertex("Doomed").set("id", -1).save();
        for (int i = 0; i < 100; i++) {
          final MutableVertex next = database.newVertex("Doomed").set("id", i).save();
          previous.newEdge("Link", next);
          previous = next;
        }
      });
    }
    case EXTERNAL_PROPERTY -> {
      schema.createDocumentType("Doomed").createProperty("blob", Type.STRING).setExternal(true);
      database.transaction(() -> {
        for (int i = 0; i < 100; i++)
          database.newDocument("Doomed").set("id", i, "blob", "value " + i).save();
      });
    }
    case SUPER_AND_SUB_TYPE -> {
      schema.createDocumentType("Parent").createProperty("id", Type.INTEGER);
      schema.getType("Parent").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      schema.createDocumentType("Doomed").addSuperType("Parent");
      schema.createDocumentType("Child").addSuperType("Doomed");
      database.transaction(() -> {
        insert("Parent", 0, 100);
        insert("Doomed", 100, 100);
        insert("Child", 200, 100);
      });
    }
    }
  }

  private void createTimeSeries() {
    database.command("sql", "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 1").close();
  }

  private void insert(final String typeName, final int from, final int count) {
    for (int i = from; i < from + count; i++) {
      final MutableDocument document = database.newDocument(typeName);
      document.set("id", i, "name", "name " + i).save();
    }
  }

  private void assertDoomedIsGoneFromDisk() {
    try {
      assertThat(Files.readString(schemaFile())).doesNotContain("Doomed");
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
    assertThat(doomedFiles()).isEmpty();
    assertThat(manifest()).doesNotExist();
  }

  private static List<String> keptFiles(final TypeIndex index) {
    return Stream.of(index.getIndexesOnBuckets()).map(IndexInternal::getMostRecentFileName).toList();
  }

  /** The entry of a bucket index is keyed by its file. The name the index answers to, which a compaction does not change, is in it. */
  private Set<String> keptFilesInTheSchemaFile() throws IOException {
    return new JSONObject(Files.readString(schemaFile())).getJSONObject("types").getJSONObject("Kept").getJSONObject("indexes").keySet();
  }

  private List<String> doomedFiles() {
    return CrashImages.files(databasePath()).stream().filter(name -> name.startsWith("Doomed")).toList();
  }

  private List<String> listedChecksums(final Path file) throws IOException {
    final JSONArray files = new JSONObject(Files.readString(manifest())).getJSONArray("files");
    for (int i = 0; i < files.length(); i++)
      if (databasePath().resolve(files.getJSONObject(i).getString("path")).equals(file.toAbsolutePath().normalize()))
        return files.getJSONObject(i).getJSONArray("schemaChecksums").toListOfStrings();
    return List.of();
  }

  private String schemaChecksum() throws IOException {
    return DroppedFilesManifest.checksumOf(Files.readAllBytes(schemaFile()));
  }

  private String previousSchemaChecksum() throws IOException {
    return DroppedFilesManifest.checksumOf(Files.readAllBytes(databasePath().resolve(LocalSchema.SCHEMA_PREV_FILE_NAME)));
  }

  private Path databasePath() {
    return Path.of(getDatabasePath()).toAbsolutePath().normalize();
  }

  private Path schemaFile() {
    return databasePath().resolve(LocalSchema.SCHEMA_FILE_NAME);
  }

  private Path manifest() {
    return databasePath().resolve(DroppedFilesManifest.FILE_NAME);
  }

  private static void move(final Path from, final Path to, final boolean leaveADirectory) {
    try {
      Files.move(from, to);
      if (leaveADirectory)
        Files.createDirectory(from);
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
