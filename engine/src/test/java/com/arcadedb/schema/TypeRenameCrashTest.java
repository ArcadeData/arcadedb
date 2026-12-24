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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.Component;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.engine.RenamedFilesManifest;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripedEdgeList;
import com.arcadedb.index.CrashingChildJvm;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A process death inside the rename of a type (issue #15775). The files move one by one and the schema that names them by their
 * new names is saved after the last of them, so the next open has to find the type under one of its two names, with everything it
 * held: before, it found a document type with no bucket and a TIMESERIES type with an empty engine.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class TypeRenameCrashTest extends TestHelper {
  private static final int      RECORDS = 100;
  private static final String[] POINTS  = { FailPoints.TYPE_RENAME_BEFORE_FRAME, FailPoints.TYPE_RENAME_AFTER_FILE_MOVED,
      FailPoints.TYPE_RENAME_BEFORE_SAVE };

  enum Kind {DOCUMENT, VERTEX, EDGE, TIMESERIES}

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    CrashImages.deleteAll();
  }

  /** One image per file moved, and one with every file moved: the schema on disk is the old one in each. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aCrashAtAnyFileMoveOpensTheTypeUnderItsOldName(final Kind kind) {
    create(kind, "Old");
    final String before = CrashImages.describe(CrashImages.now(database));

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().getType("Old").rename("Renamed"), POINTS);

    // Before the frame, after each file, before the save: a type has two files at the very least
    assertThat(images).hasSizeGreaterThanOrEqualTo(4);
    assertThat(images.subList(1, images.size())).allMatch(image -> Files.exists(image.resolve(RenamedFilesManifest.FILE_NAME)));
    for (int i = 0; i < images.size(); i++)
      assertThat(CrashImages.describe(images.get(i))).as("image %d of %d", i, images.size()).isEqualTo(before);

    assertThat(renamed(CrashImages.describe(CrashImages.now(database)))).isEqualTo(renamed(before));
    assertThat(Path.of(database.getDatabasePath(), RenamedFilesManifest.FILE_NAME)).doesNotExist();
  }

  /** The moves of a rename are known before the first of them: listing them costs one write of the manifest, not one per file. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aRenameListsItsMovesInOneWrite(final Kind kind) {
    create(kind, "Old");
    final Path manifest = Path.of(database.getDatabasePath(), RenamedFilesManifest.FILE_NAME).toAbsolutePath();
    final int[] moves = new int[1];
    final int[] writes = new int[1];
    FailPoints.arm(FailPoints.TYPE_RENAME_AFTER_FILE_MOVED, point -> ++moves[0]);

    // The unit tests run without it, and the hook is on it
    final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = path -> {
      if (path.equals(manifest))
        ++writes[0];
    };
    try {
      database.getSchema().getType("Old").rename("Renamed");
    } finally {
      FileUtils.TEST_FILE_SYNC_HOOK = null;
      GlobalConfiguration.FILE_SYNC.setValue(fileSync);
    }

    assertThat(moves[0]).isGreaterThanOrEqualTo(2);
    assertThat(writes[0]).isEqualTo(1);
  }

  /** The schema is saved once at the end of a bulk change: the files of every rename in it go back. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aCrashInABulkChangeUndoesEveryRenameInIt(final Kind kind) {
    create(kind, "Old");
    database.getSchema().createDocumentType("Other");
    database.transaction(() -> database.newDocument("Other").set("id", 1).save());
    final String before = CrashImages.describe(CrashImages.now(database));

    final List<Path> moved = new ArrayList<>();
    database.getSchema().bulkChange(() -> {
      // A file moved twice, and one moved onto the name another just left
      database.getSchema().getType("Old").rename("Middle");
      database.getSchema().getType("Middle").rename("Renamed");
      database.getSchema().getType("Other").rename("Old");
      moved.add(CrashImages.now(database));
    });

    assertThat(CrashImages.files(moved.getFirst())).contains(RenamedFilesManifest.FILE_NAME).noneMatch(name -> name.startsWith("Other"));
    assertThat(CrashImages.describe(moved.getFirst())).isEqualTo(before);
    assertThat(database.getSchema().existsType("Renamed")).isTrue();
    assertThat(Path.of(database.getDatabasePath(), RenamedFilesManifest.FILE_NAME)).doesNotExist();
  }

  /**
   * A type created under the name a rename just left, in the same schema change: its files would be on disk beside the ones the open
   * moves back, under one component name. The rename is published before the new type takes the name.
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aTypeCreatedUnderTheNameARenameLeftOpensAfterACrash(final Kind kind) {
    create(kind, "Old");
    final String before = CrashImages.describe(CrashImages.now(database));

    final List<Path> created = new ArrayList<>();
    database.getSchema().bulkChange(() -> {
      database.getSchema().getType("Old").rename("Renamed");
      createEmpty(kind, "Old");
      created.add(CrashImages.now(database));
    });

    // The crash image opens, and the renamed type is in it with what it held, under the name it was published with
    final String image = CrashImages.describe(created.getFirst());
    final List<String> ofTheType = renamed(before).lines()
        .filter(line -> line.matches("(type|edges of|samples of|shard \\d+ of) Renamed .*") || line.startsWith("index Renamed[")).toList();
    assertThat(ofTheType).isNotEmpty();
    assertThat(image.lines().toList()).containsAll(ofTheType);
    assertThat(CrashImages.files(created.getFirst())).doesNotContain(RenamedFilesManifest.FILE_NAME);
  }

  /** The rename put back what it had moved: the open that follows a crash must not move anything. */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aCrashAfterARenameThatFailedAndRolledBackChangesNothing(final Kind kind) throws IOException {
    create(kind, "Old");
    final String before = CrashImages.describe(CrashImages.now(database));

    // A directory that is not empty where the second file of the type would move to: the move of that file fails, after the first moved
    final String second = kind == Kind.TIMESERIES ? "Old_shard_1" : database.getSchema().getType("Old").getBuckets(false).get(1).getName();
    final PaginatedComponentFile file = (PaginatedComponentFile) ((DatabaseInternal) database).getFileManager()
        .getFileByComponentName(second);
    final Path inTheWay = Files.createDirectory(
        Path.of(database.getDatabasePath(), file.fileNameOfComponent(second.replace("Old", "Renamed"))));
    Files.createFile(inTheWay.resolve("child"));
    final int[] moves = new int[1];
    FailPoints.arm(FailPoints.TYPE_RENAME_AFTER_FILE_MOVED, point -> ++moves[0]);

    assertThatThrownBy(() -> database.getSchema().getType("Old").rename("Renamed")).isInstanceOf(SchemaException.class);

    FailPoints.disarmAll();
    Files.delete(inTheWay.resolve("child"));
    Files.delete(inTheWay);
    assertThat(moves[0]).as("files moved, there and back").isGreaterThanOrEqualTo(2);
    assertThat(database.getSchema().existsType("Old")).isTrue();
    final Path rolledBack = CrashImages.now(database);
    assertThat(CrashImages.describe(rolledBack)).isEqualTo(before);

    // And the type can still be renamed, and a crash after that rename goes back to the same state
    final List<Path> images = CrashImages.take(database, () -> database.getSchema().getType("Old").rename("Renamed"),
        FailPoints.TYPE_RENAME_BEFORE_SAVE);
    assertThat(CrashImages.describe(images.getFirst())).isEqualTo(before);
    assertThat(renamed(CrashImages.describe(CrashImages.now(database)))).isEqualTo(renamed(before));
  }

  /**
   * A failure between the move of a file and the new name of its component left the component disagreeing with its file, which the rollback
   * of the rename did not know had moved (issue #15871).
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aFailureRightAfterAFileMovedPutsEveryFileBack(final Kind kind) throws IOException {
    create(kind, "Old");
    final int[] moves = new int[1];
    FailPoints.arm(FailPoints.TYPE_RENAME_AFTER_FILE_MOVED, point -> ++moves[0]);
    database.getSchema().getType("Old").rename("Renamed");
    final int filesToMove = moves[0];
    FailPoints.disarmAll();
    database.getSchema().getType("Renamed").rename("Old");
    final String before = CrashImages.describe(CrashImages.now(database));

    for (final int failing : new int[] { 1, 2, filesToMove }) {
      if (kind == Kind.TIMESERIES && failing == 2)
        // A sealed file, which is not a component
        continue;
      moves[0] = 0;
      FailPoints.arm(FailPoints.TYPE_RENAME_AFTER_FILE_MOVED, point -> {
        if (++moves[0] == failing)
          throw new SchemaException("injected at " + point);
      });

      assertThatThrownBy(() -> database.getSchema().getType("Old").rename("Renamed")).as("move %d", failing)
          .isInstanceOf(SchemaException.class).hasMessageNotContaining("corrupted");

      FailPoints.disarmAll();
      assertThat(CrashImages.files(Path.of(database.getDatabasePath()))).as("move %d", failing)
          .noneMatch(name -> name.startsWith("Renamed"));
      assertComponentsAgreeWithTheirFiles();
      assertThat(CrashImages.describe(CrashImages.now(database))).as("move %d", failing).isEqualTo(before);
    }

    database.getSchema().getType("Old").rename("Renamed");
    assertComponentsAgreeWithTheirFiles();
    assertThat(renamed(CrashImages.describe(CrashImages.now(database)))).isEqualTo(renamed(before));
  }

  private void assertComponentsAgreeWithTheirFiles() {
    final FileManager fileManager = ((DatabaseInternal) database).getFileManager();
    final LocalSchema schema = (LocalSchema) database.getSchema().getEmbedded();
    for (final ComponentFile file : fileManager.getFiles()) {
      if (file == null)
        continue;
      assertThat(Path.of(file.getFilePath())).exists();
      assertThat(fileManager.getFileByComponentName(file.getComponentName())).isSameAs(file);
      final Component component = schema.getFileByIdIfExists(file.getFileId());
      if (component != null)
        assertThat(component.getName()).isEqualTo(file.getComponentName());
    }
  }

  /**
   * The super-node stripe buckets carry the name of the type as it is, the others its encoded name: the moves of both are listed at once,
   * and a stripe bucket of the new name dropped in the same schema change is gone before one is moved onto it (issue #15871).
   */
  @Test
  void theStripeBucketsOfATypeWhoseNameIsEncodedAreRenamedAsTheOthers() {
    final String encoded = "Citt\u00e0 nuova";
    create(Kind.VERTEX, "Old");
    database.getSchema().createBucket(StripedEdgeList.stripeBucketName("Old", 0));
    final Bucket inTheWay = database.getSchema().createBucket(StripedEdgeList.stripeBucketName(encoded, 0));
    final Path droppedFile = Path.of(((DatabaseInternal) database).getFileManager().getFile(inTheWay.getFileId()).getFilePath());
    final Path manifest = Path.of(database.getDatabasePath(), RenamedFilesManifest.FILE_NAME).toAbsolutePath();
    final int[] writes = new int[1];

    final boolean fileSync = GlobalConfiguration.FILE_SYNC.getValueAsBoolean();
    GlobalConfiguration.FILE_SYNC.setValue(true);
    FileUtils.TEST_FILE_SYNC_HOOK = path -> {
      if (path.equals(manifest))
        ++writes[0];
    };
    try {
      database.getSchema().bulkChange(() -> {
        database.getSchema().dropBucket(inTheWay.getName());
        assertThat(droppedFile).exists();
        database.getSchema().getType("Old").rename(encoded);
        assertThat(droppedFile).doesNotExist();
      });
    } finally {
      FileUtils.TEST_FILE_SYNC_HOOK = null;
      GlobalConfiguration.FILE_SYNC.setValue(fileSync);
    }

    assertThat(writes[0]).as("writes of the manifest of renamed files").isEqualTo(1);
    assertThat(database.getSchema().existsBucket(StripedEdgeList.stripeBucketName(encoded, 0))).isTrue();
    reopenDatabase();
    assertThat(database.countType(encoded, false)).isEqualTo(RECORDS);
  }

  /** A READ_ONLY open moves no file, and must not answer a type without its records either. */
  @Test
  void aReadOnlyOpenIsRefusedWhileAFileHasToMoveBack() throws IOException {
    create(Kind.DOCUMENT, "Old");
    final List<Path> images = CrashImages.take(database, () -> database.getSchema().getType("Old").rename("Renamed"),
        FailPoints.TYPE_RENAME_BEFORE_SAVE);
    final Path image = images.getFirst();
    // Without the lock a crash leaves, which refuses a READ_ONLY open by itself
    Files.delete(image.resolve(NodeLocalFiles.DATABASE_LOCK_FILE_NAME));

    try (final DatabaseFactory factory = new DatabaseFactory(image.toString())) {
      assertThatThrownBy(() -> factory.open(ComponentFile.MODE.READ_ONLY)).isInstanceOf(DatabaseMetadataException.class)
          .hasMessageContaining("read only").hasMessageContaining("Old_");
    }
    assertThat(CrashImages.files(image)).contains(RenamedFilesManifest.FILE_NAME).anyMatch(name -> name.startsWith("Renamed_0."));

    try (final DatabaseFactory factory = new DatabaseFactory(image.toString()); final Database db = factory.open()) {
      assertThat(CrashImages.scanCount(db, "Old")).isEqualTo(RECORDS);
    }
    assertThat(image.resolve(RenamedFilesManifest.FILE_NAME)).doesNotExist();
    try (final DatabaseFactory factory = new DatabaseFactory(image.toString());
        final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
      int records = 0;
      for (final Iterator<Record> it = db.iterateType("Old", false); it.hasNext(); it.next())
        ++records;
      assertThat(records).isEqualTo(RECORDS);
    }
  }

  @Tag("slow")
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aKillDuringARenameRecovers(final Kind kind) throws Exception {
    create(kind, "Old");
    final String before = CrashImages.describe(CrashImages.now(database));
    final Path killed = CrashImages.now(database);

    for (final String point : new String[] { FailPoints.TYPE_RENAME_AFTER_FILE_MOVED, FailPoints.TYPE_RENAME_BEFORE_SAVE }) {
      final CrashingChildJvm.Result child = CrashingChildJvm.run(TypeRenameCrashTest.class, 120, killed.toString(), point);

      assertThat(child.exitCode()).as(child.output()).isEqualTo(FailPoints.HALT_EXIT_CODE);
      assertThat(CrashImages.describe(killed)).as(point).isEqualTo(before);
    }
  }

  /** The child of {@link #aKillDuringARenameRecovers}: the database, and the point of the rename it dies at. */
  public static void main(final String[] args) {
    try (final DatabaseFactory factory = new DatabaseFactory(args[0]); final Database db = factory.open()) {
      FailPoints.arm(args[1], FailPoints.HALT);
      db.getSchema().getType("Old").rename("Renamed");
    }
  }

  /**
   * The description of a database with the type under its new name. An index on a bucket keeps the name it was created with when its
   * file moves, so those lines are left out: the index of the type, which lists them, is there.
   */
  private static String renamed(final String description) {
    return description.lines().filter(line -> !line.matches("index (Old|Renamed)_\\d+_\\d+ .*")).map(line -> line.replace("Old", "Renamed"))
        .collect(Collectors.joining("\n"));
  }

  private void create(final Kind kind, final String typeName) {
    final Schema schema = database.getSchema();
    switch (kind) {
    case DOCUMENT -> {
      schema.buildDocumentType().withName(typeName).withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
      schema.getType(typeName).createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument(typeName).set("id", i).save();
      });
    }
    case VERTEX -> {
      schema.buildVertexType().withName(typeName).withTotalBuckets(2).create();
      schema.createEdgeType("Link");
      insertRing(typeName, "Link");
    }
    case EDGE -> {
      schema.buildEdgeType().withName(typeName).withTotalBuckets(2).create();
      schema.createVertexType("End");
      insertRing("End", typeName);
    }
    case TIMESERIES -> {
      database.command("sql", "CREATE TIMESERIES TYPE " + typeName + " TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 2")
          .close();
      insertSamples(typeName, 0, RECORDS);
      try {
        ((LocalTimeSeriesType) schema.getType(typeName)).getEngine().compactAll();
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
      // Some in the sealed files, some in the mutable buckets
      insertSamples(typeName, RECORDS, 10);
    }
    }
  }

  private void createEmpty(final Kind kind, final String typeName) {
    final Schema schema = database.getSchema();
    switch (kind) {
    case DOCUMENT -> schema.buildDocumentType().withName(typeName).withTotalBuckets(2).create();
    case VERTEX -> schema.buildVertexType().withName(typeName).withTotalBuckets(2).create();
    case EDGE -> schema.buildEdgeType().withName(typeName).withTotalBuckets(2).create();
    case TIMESERIES -> database.command("sql",
        "CREATE TIMESERIES TYPE " + typeName + " TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 2").close();
    }
  }

  private void insertRing(final String vertexType, final String edgeType) {
    database.transaction(() -> {
      final MutableVertex first = database.newVertex(vertexType).set("id", 0).save();
      MutableVertex previous = first;
      for (int i = 1; i < RECORDS; i++) {
        final MutableVertex next = database.newVertex(vertexType).set("id", i).save();
        previous.newEdge(edgeType, next);
        previous = next;
      }
      previous.newEdge(edgeType, first);
    });
  }

  private void insertSamples(final String typeName, final int from, final int count) {
    database.transaction(() -> {
      for (int i = from; i < from + count; i++)
        database.command("sql", "INSERT INTO " + typeName + " SET ts = ?, sensor = ?, value = ?", 1_000L * (i + 1), "s" + i % 5,
            (double) i).close();
    });
  }
}
