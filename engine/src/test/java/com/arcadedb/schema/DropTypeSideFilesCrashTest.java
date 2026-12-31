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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.RenamedFilesManifest;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarStore;
import com.arcadedb.index.columnar.FacetOracle;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * As {@link DropTypeCrashTest}, for the types and indexes that keep files the {@code FileManager} does not know (issue #14339): a
 * process death during a drop leaves them all there, or leaves none.
 */
class DropTypeSideFilesCrashTest extends TestHelper {
  private static final String[] EVERY_POINT = { FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.SCHEMA_AFTER_DROP_MANIFEST,
      FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, FailPoints.SCHEMA_AFTER_FILE_DELETED };
  private static final int      RECORDS     = 200;

  enum Kind {TIMESERIES, VECTOR, VECTOR_PRODUCT, FULL_TEXT, GEOSPATIAL, HASH, SPARSE_VECTOR, COLUMNAR}

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    CrashImages.deleteAll();
  }

  @ParameterizedTest
  @EnumSource(Kind.class)
  void everyImageOfADropIsTheStateBeforeOrAfter(final Kind kind) {
    create("Doomed", kind);
    // A projection is rebuilt from the records when it is not there: what it answers is compared, not its files
    final List<String> filesBefore = CrashImages.files(databasePath()).stream()
        .filter(name -> !name.startsWith(ColumnarStore.ROOT_DIR)).toList();
    final String before = CrashImages.describe(CrashImages.now(database));

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().dropType("Doomed"), EVERY_POINT);
    final String after = CrashImages.describe(CrashImages.now(database));

    assertThat(before).contains("Doomed");
    assertThat(after).doesNotContain("Doomed").doesNotContain(ColumnarStore.ROOT_DIR).doesNotContain(DroppedFilesManifest.FILE_NAME);
    assertThat(images).hasSizeGreaterThanOrEqualTo(4);
    // Read before the open, which builds again some of what is missing. The third one is taken before the first deletion
    for (int i = 0; i < 3; i++)
      assertThat(CrashImages.files(images.get(i))).as("files of image %d", i).containsAll(filesBefore);
    for (int i = 0; i < images.size(); i++)
      assertThat(CrashImages.describe(images.get(i))).as("image %d, %s", i, images.get(i)).isEqualTo(i < 2 ? before : after);
  }

  @ParameterizedTest
  @EnumSource(Kind.class)
  void theDatabaseDirectoryHoldsNoFileOfTheDroppedType(final Kind kind) {
    // A close writes a file the first open does not find
    reopenDatabase();
    final List<String> empty = List.copyOf(CrashImages.files(databasePath()));
    create("Doomed", kind);
    assertThat(CrashImages.files(databasePath())).hasSizeGreaterThan(empty.size());

    database.getSchema().dropType("Doomed");

    assertThat(CrashImages.files(databasePath())).containsExactlyElementsOf(empty);
    reopenDatabase();
    assertThat(CrashImages.files(databasePath())).containsExactlyElementsOf(empty);
  }

  @ParameterizedTest
  @EnumSource(value = Kind.class, names = { "TIMESERIES", "VECTOR_PRODUCT" })
  void aTypeNameThatIsNotAsciiIsCleanedUpAtOpen(final Kind kind) {
    create("Citt\u00e0", kind);
    final List<String> files = filesOf("Citt");

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().dropType("Citt\u00e0"),
        FailPoints.SCHEMA_AFTER_DROP_PUBLISHED);

    assertThat(images).hasSize(1);
    assertThat(files).isNotEmpty();
    assertThat(CrashImages.files(images.getFirst())).containsAll(files).contains(DroppedFilesManifest.FILE_NAME);
    assertThat(CrashImages.describe(images.getFirst())).doesNotContain("Citt").doesNotContain(DroppedFilesManifest.FILE_NAME);
  }

  /** The database of the index is closed already: the files go all the same, the side files with them, and nothing is thrown. */
  @ParameterizedTest
  @EnumSource(value = Kind.class, names = { "VECTOR", "VECTOR_PRODUCT" })
  void aVectorIndexDroppedAfterItsDatabaseWasClosedLeavesNoFile(final Kind kind) {
    create("Doomed", kind);
    final List<IndexInternal> indexes = List.of(indexesOnBuckets("Doomed", "embedding"));
    database.close();
    final List<String> before = List.copyOf(CrashImages.files(databasePath()));
    final List<String> indexFiles = before.stream().filter(name -> indexes.stream().anyMatch(index -> name.startsWith(index.getName())))
        .toList();
    assertThat(indexFiles).anyMatch(name -> name.endsWith(".vecgraphfp")).anyMatch(name -> name.endsWith(".vecordmap"));
    if (kind == Kind.VECTOR_PRODUCT)
      assertThat(indexFiles).anyMatch(name -> name.endsWith(".vecpq"));

    for (final IndexInternal index : indexes)
      index.drop();

    assertThat(CrashImages.files(databasePath()))
        .containsExactlyElementsOf(before.stream().filter(name -> !indexFiles.contains(name)).toList());
    // For the teardown, which drops the database through its handle
    database = factory.open();
  }

  @Test
  void aVectorIndexDroppedAndCreatedAgainInABulkChangeKeepsItsOwnSideFiles() {
    create("Doomed", Kind.VECTOR_PRODUCT);
    final List<String> oldFiles = filesOf("Doomed").stream().filter(name -> name.contains("vec")).toList();

    database.getSchema().bulkChange(() -> {
      database.getSchema().dropIndex("Doomed[embedding]");
      createVectorIndex("Doomed", Kind.VECTOR_PRODUCT);
    });

    final List<String> newFiles = filesOf("Doomed").stream().filter(name -> name.contains("vec")).toList();
    assertThat(newFiles).hasSameSizeAs(oldFiles).doesNotContainAnyElementsOf(oldFiles);
    assertThat(CrashImages.describe(CrashImages.now(database))).contains("found=" + RECORDS)
        .doesNotContain(DroppedFilesManifest.FILE_NAME);
  }

  /** The sealed files of the dropped type are still there when the other one is to take their names. */
  /** Until the schema that names the new graph is on disk, a crash opens the replaced one, with what vouches for it (issue #15871). */
  @Test
  void theSideFilesOfAGraphReplacedInABulkChangeStayUntilTheSchemaIsSaved() {
    create("Kept", Kind.VECTOR);
    final List<String> replaced = sideFilesOfTheGraphs("Kept");

    database.getSchema().bulkChange(() -> {
      compactVectors("Kept");
      assertThat(filesOf("Kept")).containsAll(replaced);
    });

    assertThat(filesOf("Kept")).doesNotContainAnyElementsOf(replaced);
    assertThat(sideFilesOfTheGraphs("Kept")).hasSameSizeAs(replaced);
  }

  /** One of the two side files that cannot be deleted does not keep the other, which vouches for a graph that is gone (issue #15871). */
  @Test
  void anOrdinalMapThatCannotBeDeletedDoesNotKeepTheManifestOfTheGraph() throws IOException {
    create("Kept", Kind.VECTOR);
    final List<String> replaced = sideFilesOfTheGraphs("Kept");
    final Path ordinalMap = databasePath().resolve(replaced.stream().filter(name -> name.endsWith(".vecordmap")).findFirst().orElseThrow());
    Files.delete(ordinalMap);
    Files.createDirectory(ordinalMap);
    Files.createFile(ordinalMap.resolve("child"));

    compactVectors("Kept");

    assertThat(ordinalMap).exists();
    assertThat(filesOf("Kept")).doesNotContainAnyElementsOf(replaced.stream().filter(name -> name.endsWith(".vecgraphfp")).toList());
    Files.delete(ordinalMap.resolve("child"));
    Files.delete(ordinalMap);
  }

  private List<String> sideFilesOfTheGraphs(final String typeName) {
    return filesOf(typeName).stream().filter(name -> name.endsWith(".vecgraphfp") || name.endsWith(".vecordmap")).toList();
  }

  private void compactVectors(final String typeName) {
    for (final IndexInternal index : indexesOnBuckets(typeName, "embedding"))
      try {
        assertThat(index.scheduleCompaction() && index.compact()).isTrue();
      } catch (final IOException | InterruptedException e) {
        throw new IllegalStateException(e);
      }
  }

  @Test
  void aTimeSeriesTypeTakesTheNameOfOneDroppedInTheSameBulkChange() {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    final String expected = samplesOf("Other");

    database.getSchema().bulkChange(() -> {
      database.getSchema().dropType("Doomed");
      database.getSchema().getType("Other").rename("Doomed");
    });

    assertThat(samplesOf("Doomed")).isEqualTo(expected.replace("Other", "Doomed"));
    assertThat(filesOf("Other")).isEmpty();
    assertThat(filesOf(DroppedFilesManifest.FILE_NAME)).isEmpty();
  }

  /** A backup keeps the component files of the dropped type, so its manifest outlives the deletion of the sealed ones. */
  @Test
  void aTypeThatTakesTheNameOfADroppedOneKeepsItsSamplesWhileABackupRuns() {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    try (final PageSnapshot window = openWindow()) {
      assertTheRenamedTypeKeepsItsSamples(() -> {
      });
    }
  }

  @Test
  void aTypeThatTakesTheNameOfADroppedOneKeepsItsSamplesWhenAFileCannotBeDeleted() {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    final Path tags = databasePath().resolve(filesOf("Doomed_tags").getFirst());
    blockWhenPublished(tags);
    assertTheRenamedTypeKeepsItsSamples(() -> unblock(tags));
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aTypeCreatedAgainUnderTheNameOfADroppedOneKeepsItsSamplesWhileABackupRuns(final boolean sameBulkChange) {
    create("Doomed", Kind.TIMESERIES);
    final List<Path> images = new ArrayList<>();
    final List<byte[]> samples = new ArrayList<>();
    try (final PageSnapshot window = openWindow()) {
      if (!sameBulkChange)
        database.getSchema().dropType("Doomed");
      database.getSchema().bulkChange(() -> {
        if (sameBulkChange)
          database.getSchema().dropType("Doomed");
        database.command("sql",
            "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 2").close();
        insertSamples("Doomed", 0);
        compact("Doomed");
        samples.addAll(sealedContent(databasePath(), "Doomed"));
        FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, point -> images.add(CrashImages.now(database)));
      });
      FailPoints.disarm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST);
      images.add(CrashImages.now(database));
    }

    assertThat(images).hasSize(2);
    final Path atTheLastSave = images.getFirst();
    CrashImages.describe(atTheLastSave);
    assertThat(CrashImages.files(atTheLastSave)).contains("Doomed_shard_0.ts.sealed", "Doomed_shard_1.ts.sealed");
    assertThat(sealedContent(atTheLastSave, "Doomed")).usingRecursiveComparison().isEqualTo(samples);
    assertThat(CrashImages.describe(images.getLast())).contains("samples of Doomed read=" + RECORDS);
  }

  /**
   * A schema load while a drop is queued that no schema on disk has published, as on a leader deposed in the middle of a DROP TYPE: the
   * schema the load reads still has the type, so the sealed file is the live one of that type. It stays, and leaves the queue, so no
   * later save deletes it either.
   */
  @Test
  void aSchemaLoadKeepsTheSealedFileOfADropNoSchemaPublished() throws IOException {
    create("Kept", Kind.TIMESERIES);
    final String samples = samplesOf("Kept");
    final List<byte[]> sealed = sealedContent(databasePath(), "Kept");
    final FileManager fileManager = ((DatabaseInternal) database).getFileManager();
    final Path path = databasePath().resolve("Kept_shard_0.ts.sealed");
    fileManager.beginDeferringDrops();
    try {
      fileManager.deleteSideFile(path);
    } finally {
      fileManager.endDeferringDrops();
    }
    assertThat(fileManager.isPendingDrop(path)).isTrue();

    ((LocalSchema) database.getSchema().getEmbedded()).load(ComponentFile.MODE.READ_WRITE, true);

    assertThat(sealedContent(databasePath(), "Kept")).usingRecursiveComparison().isEqualTo(sealed);
    assertThat(fileManager.isPendingDrop(path)).isFalse();
    assertThat(samplesOf("Kept")).isEqualTo(samples);

    database.getSchema().createDocumentType("Later");
    reopenDatabase();
    assertThat(sealedContent(databasePath(), "Kept")).usingRecursiveComparison().isEqualTo(sealed);
    assertThat(samplesOf("Kept")).isEqualTo(samples);
  }

  /**
   * The manifest is written before the schema: a save that fails in between leaves the queued drop listed while the schema on disk
   * still names the file. Being listed is not being published, so a load of that schema keeps the file.
   */
  @Test
  void aSchemaLoadKeepsTheSealedFileOfADropListedByASaveThatFailed() throws IOException {
    create("Kept", Kind.TIMESERIES);
    final String samples = samplesOf("Kept");
    final List<byte[]> sealed = sealedContent(databasePath(), "Kept");
    final FileManager fileManager = ((DatabaseInternal) database).getFileManager();
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    final Path path = databasePath().resolve("Kept_shard_0.ts.sealed");
    fileManager.beginDeferringDrops();
    try {
      fileManager.deleteSideFile(path);
    } finally {
      fileManager.endDeferringDrops();
    }
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_MANIFEST, FailPoints.THROW);
    assertThatThrownBy(schema::saveConfigurationOrThrow).isInstanceOf(FailPoints.FailPointException.class);
    FailPoints.disarmAll();
    assertThat(listedSealedFiles()).containsExactly("Kept_shard_0.ts.sealed");

    schema.load(ComponentFile.MODE.READ_WRITE, true);

    assertThat(sealedContent(databasePath(), "Kept")).usingRecursiveComparison().isEqualTo(sealed);
    assertThat(fileManager.isPendingDrop(path)).isFalse();
    assertThat(samplesOf("Kept")).isEqualTo(samples);
    assertThat(listedSealedFiles()).isEmpty();

    database.getSchema().createDocumentType("Later");
    reopenDatabase();
    assertThat(sealedContent(databasePath(), "Kept")).usingRecursiveComparison().isEqualTo(sealed);
    assertThat(samplesOf("Kept")).isEqualTo(samples);
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aSealedFileThatCannotBeDeletedRefusesATypeOfItsName(final boolean reopened) throws IOException {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    final Path sealed = databasePath().resolve("Doomed_shard_0.ts.sealed");
    blockWhenPublished(sealed);
    database.getSchema().dropType("Doomed");
    if (reopened)
      reopenDatabase();
    final String other = samplesOf("Other");
    final List<String> files = filesOf("Other");
    assertThat(listedSealedFiles()).containsExactly("Doomed_shard_0.ts.sealed");

    for (final Runnable statement : List.<Runnable>of(() -> database.getSchema().getType("Other").rename("Doomed"),
        () -> database.command("sql", "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts FIELDS (value DOUBLE) SHARDS 1").close())) {
      assertThatThrownBy(statement::run).isInstanceOf(NeedRetryException.class).hasMessageContaining(sealed.getFileName().toString());

      assertThat(database.getSchema().existsType("Doomed")).isFalse();
      // The change that was refused still saves the schema, which the entry follows
      assertThat(listedSealedFiles()).containsExactly("Doomed_shard_0.ts.sealed");
      final byte[] schema = Files.readAllBytes(databasePath().resolve("schema.json"));
      assertThat(Files.readString(manifest())).contains(DroppedFilesManifest.checksumOf(schema));
      assertThat(filesOf("Other")).isEqualTo(files);
      assertThat(samplesOf("Other")).isEqualTo(other);
      assertThat(sealed).exists();
    }

    // The next statement deletes it, whichever open dropped it (issue #15871)
    unblock(sealed);
    database.getSchema().getType("Other").rename("Doomed");
    assertThat(samplesOf("Doomed")).isEqualTo(other.replace("Other", "Doomed"));
    assertThat(manifest()).doesNotExist();
  }

  /** A READ_ONLY open deletes and rewrites nothing, and still knows the leftover the schema on disk no longer names (issue #14339). */
  @Test
  void aReadOnlyOpenKnowsTheLeftoverOfAPublishedDropAndDeletesNothing() throws IOException {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    final Path sealed = databasePath().resolve("Doomed_shard_0.ts.sealed");
    blockWhenPublished(sealed);
    database.getSchema().dropType("Doomed");
    final byte[] listed = Files.readAllBytes(manifest());

    reopenDatabaseInReadOnlyMode();

    assertThat(database.getSchema().getEmbedded().getPublishedDropPaths()).containsExactly(sealed.toAbsolutePath().normalize());
    assertThat(sealed).exists();
    assertThat(Files.readAllBytes(manifest())).isEqualTo(listed);
    unblock(sealed);

    // The next READ_WRITE open deletes it (the teardown's integrity check needs a writable database too)
    reopenDatabase();
    assertThat(sealed).doesNotExist();
  }

  /** The manifest still lists the sealed files that are gone, so a file created there would be deleted by the next open. */
  @Test
  void aManifestThatCannotBeWrittenAgainRefusesATypeOfTheListedName() throws IOException {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    final String other = samplesOf("Other");
    try (final PageSnapshot window = openWindow()) {
      blockWhenPublished(manifest());
      database.getSchema().dropType("Doomed");
      assertThat(filesOf("Doomed")).noneMatch(name -> name.endsWith(".ts.sealed"));

      assertThatThrownBy(() -> database.getSchema().getType("Other").rename("Doomed")).isInstanceOf(NeedRetryException.class);
      assertThat(database.getSchema().existsType("Other")).isTrue();

      unblock(manifest());
      assertThat(samplesOf("Other")).isEqualTo(other);
      database.getSchema().getType("Other").rename("Doomed");
      assertThat(samplesOf("Doomed")).isEqualTo(other.replace("Other", "Doomed"));
    }
  }

  @Test
  void theSaveAfterTheBackupLeavesNoFileOfTheDroppedTypeAndNoManifest() {
    create("Doomed", Kind.TIMESERIES);
    create("Other", Kind.TIMESERIES);
    final List<String> expected = filesOf("Other").stream().map(name -> name.replace("Other", "Doomed")).toList();
    try (final PageSnapshot window = openWindow()) {
      database.getSchema().bulkChange(() -> {
        database.getSchema().dropType("Doomed");
        assertThat(manifest()).doesNotExist();
        database.getSchema().getType("Other").rename("Doomed");
        assertThat(listedSealedFiles()).isEmpty();
      });
      assertThat(manifest()).exists();
    }

    database.getSchema().createDocumentType("Another");

    assertThat(manifest()).doesNotExist();
    assertThat(filesOf("Doomed")).containsExactlyElementsOf(expected);
  }

  /** The image is taken at the save that ends the change: the schema on disk is the one the manifest was written for. */
  private void assertTheRenamedTypeKeepsItsSamples(final Runnable beforeTheLastSave) {
    final List<byte[]> samples = sealedContent(databasePath(), "Other");
    final List<Path> images = new ArrayList<>();
    database.getSchema().bulkChange(() -> {
      database.getSchema().dropType("Doomed");
      database.getSchema().getType("Other").rename("Doomed");
      beforeTheLastSave.run();
      FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, point -> images.add(CrashImages.now(database)));
    });

    assertThat(images).hasSize(1);
    final Path image = images.getFirst();
    assertThat(sealedContent(image, "Doomed")).usingRecursiveComparison().isEqualTo(samples);
    // The schema on disk still names the type by its old name: the open brings its files back under it, byte for byte (issue #15775)
    final String description = CrashImages.describe(image);
    assertThat(description).contains("type Other ").doesNotContain("type Doomed ");
    assertThat(CrashImages.files(image)).contains("Other_shard_0.ts.sealed", "Other_shard_1.ts.sealed")
        .doesNotContain("Doomed_shard_0.ts.sealed", "Doomed_shard_1.ts.sealed", RenamedFilesManifest.FILE_NAME);
    assertThat(sealedContent(image, "Other")).usingRecursiveComparison().isEqualTo(samples);
  }

  private static List<byte[]> sealedContent(final Path directory, final String typeName) {
    try {
      return List.of(Files.readAllBytes(directory.resolve(typeName + "_shard_0.ts.sealed")),
          Files.readAllBytes(directory.resolve(typeName + "_shard_1.ts.sealed")));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private PageSnapshot openWindow() {
    final DatabaseInternal db = (DatabaseInternal) database;
    return db.getPageManager().openSnapshot(db);
  }

  /** Puts a directory that is not empty in the place of {@code file} once the drop is published: it can be neither deleted nor replaced. */
  private static void blockWhenPublished(final Path file) {
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
      FailPoints.disarm(point);
      try {
        Files.move(file, file.resolveSibling("aside"));
        Files.createDirectory(file);
        Files.createFile(file.resolve("child"));
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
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

  /** The sealed files the manifest on disk lists. */
  private List<String> listedSealedFiles() {
    if (!Files.exists(manifest()))
      return List.of();
    try {
      final List<String> listed = new ArrayList<>();
      final JSONArray files = new JSONObject(Files.readString(manifest())).getJSONArray("files");
      for (int i = 0; i < files.length(); i++)
        if (files.getJSONObject(i).getString("path").endsWith(".ts.sealed"))
          listed.add(files.getJSONObject(i).getString("path"));
      return listed;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private Path manifest() {
    return databasePath().resolve(DroppedFilesManifest.FILE_NAME);
  }

  private void compact(final String typeName) {
    try {
      ((LocalTimeSeriesType) database.getSchema().getType(typeName)).getEngine().compactAll();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private void create(final String typeName, final Kind kind) {
    final Schema schema = database.getSchema();
    if (kind == Kind.TIMESERIES) {
      database.command("sql",
          "CREATE TIMESERIES TYPE `" + typeName + "` TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 2").close();
      insertSamples(typeName, 0);
      compact(typeName);
      insertSamples(typeName, RECORDS);
      assertThat(samplesOf(typeName)).contains("samples of " + typeName + " read=" + 2 * RECORDS).doesNotContain("sealed=0")
          .doesNotContain("mutable=0");
      return;
    }

    final DocumentType type = schema.buildDocumentType().withName(typeName).withTotalBuckets(2).create();
    type.createProperty("id", Type.INTEGER);
    type.createProperty("text", Type.STRING);
    type.createProperty("location", Type.STRING);
    type.createProperty("embedding", Type.ARRAY_OF_FLOATS);
    type.createProperty("tokens", Type.ARRAY_OF_INTEGERS);
    type.createProperty("weights", Type.ARRAY_OF_FLOATS);
    insertRecords(typeName, 0, RECORDS / 2);
    switch (kind) {
    case VECTOR, VECTOR_PRODUCT -> {
      insertRecords(typeName, RECORDS / 2, RECORDS / 2);
      createVectorIndex(typeName, kind);
      for (final IndexInternal index : indexesOnBuckets(typeName, "embedding"))
        ((LSMVectorIndex) index).buildVectorGraphNow();
      assertThat(filesOf(typeName.substring(0, 4))).anyMatch(name -> name.endsWith(".vecgraph"))
          .anyMatch(name -> name.endsWith(".vecgraphfp")).anyMatch(name -> name.endsWith(".vecordmap"));
      if (kind == Kind.VECTOR_PRODUCT)
        assertThat(filesOf(typeName.substring(0, 4))).anyMatch(name -> name.endsWith(".vecpq"));
      return;
    }
    case FULL_TEXT -> type.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "text");
    case GEOSPATIAL -> type.createTypeIndex(Schema.INDEX_TYPE.GEOSPATIAL, false, "location");
    case HASH -> type.createTypeIndex(Schema.INDEX_TYPE.HASH, true, "id");
    case COLUMNAR -> database.command("sql", "CREATE INDEX ON " + typeName + " (text) COLUMNAR").close();
    case SPARSE_VECTOR -> {
      database.command("sql", "CREATE INDEX ON " + typeName + " (tokens, weights) LSM_SPARSE_VECTOR METADATA { dimensions: 1000 }").close();
      // One segment, and what follows in the posting log
      for (final IndexInternal index : indexesOnBuckets(typeName, "tokens", "weights"))
        ((LSMSparseVectorIndex) index).flush();
    }
    default -> throw new IllegalArgumentException(kind.toString());
    }
    insertRecords(typeName, RECORDS / 2, RECORDS / 2);
    if (kind == Kind.COLUMNAR)
      FacetOracle.awaitCaughtUp(database);
  }

  private void createVectorIndex(final String typeName, final Kind kind) {
    database.command("sql", "CREATE INDEX ON `" + typeName + "` (embedding) LSM_VECTOR METADATA { dimensions: 8"
        + (kind == Kind.VECTOR_PRODUCT ? ", quantization: 'PRODUCT', pqClusters: 16" : "") + " }").close();
  }

  private IndexInternal[] indexesOnBuckets(final String typeName, final String... properties) {
    return ((TypeIndex) database.getSchema().getType(typeName).getPolymorphicIndexByProperties(properties)).getIndexesOnBuckets();
  }

  private void insertRecords(final String typeName, final int from, final int count) {
    final Random random = new Random(from);
    database.transaction(() -> {
      for (int i = from; i < from + count; i++) {
        final float[] embedding = new float[8];
        for (int d = 0; d < embedding.length; d++)
          embedding[d] = (float) random.nextGaussian();
        database.newDocument(typeName).set("id", i, "text", "word" + i % 10, "location", "POINT (" + i % 90 + " " + i % 45 + ")",
            "embedding", embedding, "tokens", new int[] { i, 500 + i % 7 }, "weights", new float[] { 1F, 0.5F }).save();
      }
    });
  }

  private void insertSamples(final String typeName, final int from) {
    database.transaction(() -> {
      for (int i = from; i < from + RECORDS; i++)
        database.command("sql", "INSERT INTO `" + typeName + "` SET ts = ?, sensor = ?, value = ?", 1_000L * (i + 1), "s" + i % 5,
            (double) i).close();
    });
  }

  private String samplesOf(final String typeName) {
    final StringBuilder samples = new StringBuilder();
    CrashImages.describe(CrashImages.now(database)).lines().filter(line -> line.contains(" of " + typeName + " "))
        .forEach(line -> samples.append(line).append('\n'));
    return samples.toString();
  }

  private List<String> filesOf(final String prefix) {
    return CrashImages.files(databasePath()).stream().filter(name -> name.startsWith(prefix)).toList();
  }

  private Path databasePath() {
    return Path.of(getDatabasePath()).toAbsolutePath().normalize();
  }
}
