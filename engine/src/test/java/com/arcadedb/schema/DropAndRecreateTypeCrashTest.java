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
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.CrashingChildJvm;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A type dropped and another one of the same name in the same breath, created or renamed: a process death never opens the old schema
 * on the files of the new type (issue #14339). And the drop itself, with a process that really dies.
 */
class DropAndRecreateTypeCrashTest extends TestHelper {
  private static final String[] DROP_POINTS = { FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.SCHEMA_AFTER_DROP_MANIFEST,
      FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, FailPoints.SCHEMA_AFTER_FILE_DELETED };
  /** The commits too: the one of the new record, and those the statements make on their own. */
  private static final String[] EVERY_POINT = { FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.SCHEMA_AFTER_DROP_MANIFEST,
      FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, FailPoints.SCHEMA_AFTER_FILE_DELETED, FailPoints.COMMIT_BEFORE_WAL,
      FailPoints.COMMIT_AFTER_WAL, FailPoints.COMMIT_AFTER_PUBLISH };
  private static final int      RECORDS     = 100;

  enum Kind {DOCUMENT, VERTEX, EDGE}

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    CrashImages.deleteAll();
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void dropThenCreateTheSameTypeInOneTransaction(final boolean commit) {
    createOld();

    final List<Path> images = CrashImages.take(database, () -> {
      database.begin();
      database.command("sql", "DROP TYPE Doomed").close();
      createNew();
      insertNew();
      if (commit)
        database.commit();
      else
        database.rollback();
    }, EVERY_POINT);
    images.add(CrashImages.now(database));

    assertEveryImageIsOldOrNew(images);
    assertThat(stateOf(images.getLast())).isEqualTo(commit ? "new 1" : "new 0");
  }

  @Test
  void dropThenCreateTheSameTypeInBulkChange() {
    createOld();

    final List<Path> images = CrashImages.take(database, () -> database.getSchema().bulkChange(() -> {
      database.getSchema().dropType("Doomed");
      createNew();
      database.transaction(this::insertNew);
    }), EVERY_POINT);
    images.add(CrashImages.now(database));

    assertEveryImageIsOldOrNew(images);
    assertThat(stateOf(images.getLast())).isEqualTo("new 1");
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void dropThenCreateTheSameTypeAsTimeSeries(final boolean bulkChange) {
    database.command("sql", "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts TAGS (sensor STRING) FIELDS (value DOUBLE) SHARDS 1").close();
    insertSamples("value", RECORDS);
    compact();
    // The new type has a field of its own, so an image tells which of the two it opens: the old one must keep every sample
    final Runnable statements = () -> {
      database.getSchema().dropType("Doomed");
      database.command("sql", "CREATE TIMESERIES TYPE Doomed TIMESTAMP ts TAGS (sensor STRING) FIELDS (reading DOUBLE) SHARDS 1").close();
      insertSamples("reading", 1);
    };

    final List<Path> images = CrashImages.take(database, () -> {
      if (bulkChange)
        database.getSchema().bulkChange(statements::run);
      else
        database.transaction(statements::run);
    }, EVERY_POINT);
    images.add(CrashImages.now(database));

    assertThat(images).hasSizeGreaterThan(DROP_POINTS.length);
    for (final Path image : images) {
      final String description = CrashImages.describe(image);
      if (description.contains("property Doomed.value "))
        assertThat(description).as(image.toString()).contains("samples of Doomed read=" + RECORDS + " ");
      else if (description.contains("property Doomed.reading "))
        assertThat(description).as(image.toString()).containsAnyOf("samples of Doomed read=0 ", "samples of Doomed read=1 ");
      else
        assertThat(description).as(image.toString()).doesNotContain("type Doomed ");
      assertThat(description).as(image.toString()).doesNotContain(DroppedFilesManifest.FILE_NAME);
    }
    assertThat(CrashImages.describe(images.getFirst())).contains("property Doomed.value ").contains("samples of Doomed read=" + RECORDS + " ");
    assertThat(CrashImages.describe(images.getLast())).contains("property Doomed.reading ").contains("samples of Doomed read=1 ");
  }

  @Test
  void aLeftoverFileDoesNotShadowTheTypeCreatedAgain() throws IOException {
    createOld();
    final Path bucket = databasePath().resolve(filesOf("Doomed_0.").getFirst());
    final byte[] leftover = Files.readAllBytes(bucket);
    // A directory that is not empty in the place of the file: it cannot be deleted
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
      FailPoints.disarm(point);
      try {
        Files.delete(bucket);
        Files.createDirectory(bucket);
        Files.createFile(bucket.resolve("child"));
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
    database.getSchema().dropType("Doomed");
    createNew();
    database.transaction(this::insertNew);

    final Path image = CrashImages.now(database);
    Files.delete(bucket.resolve("child"));
    // What the image has there is the file itself, as a deletion refused by the operating system leaves it
    final Path inImage = image.resolve(bucket.getFileName());
    Files.delete(inImage.resolve("child"));
    Files.delete(inImage);
    Files.write(inImage, leftover);
    assertThat(CrashImages.files(image).stream().filter(name -> name.startsWith("Doomed_0."))).hasSize(2);

    assertThat(stateOf(image)).isEqualTo("new 1");
    assertThat(inImage).doesNotExist();
  }

  @Test
  void oneSavePerDropInATransactionAndOneForABulkChange() {
    final int[] saves = new int[1];
    for (final boolean bulkChange : new boolean[] { false, true }) {
      for (int i = 0; i < 3; i++)
        database.getSchema().createDocumentType("Doomed" + i).createProperty("id", Type.INTEGER);
      final Runnable drops = () -> {
        for (int i = 0; i < 3; i++)
          database.command("sql", "DROP TYPE Doomed" + i).close();
      };
      saves[0] = 0;
      FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> saves[0]++);
      if (bulkChange)
        database.getSchema().bulkChange(drops::run);
      else
        database.transaction(drops::run);
      FailPoints.disarmAll();

      assertThat(saves[0]).as("bulkChange %s", bulkChange).isEqualTo(bulkChange ? 1 : 3);
    }
  }

  /**
   * The schema on disk must not name the dropped type any more when the files of the other one take its name. What a crash leaves then
   * is what it leaves in the middle of the same rename with the drop long published: that is the comparison.
   */
  @ParameterizedTest
  @EnumSource(Kind.class)
  void aTypeRenamedToTheNameOfOneDroppedInTheSameBulkChange(final Kind kind) {
    create("Doomed", kind, RECORDS);
    create("Other", kind, 10);
    final Path base = CrashImages.now(database);
    final String before = CrashImages.describe(CrashImages.now(database));
    final String plain = describeACrashInAPlainRename(base);

    final List<Path> moved = new ArrayList<>();
    final List<Path> images = CrashImages.take(database, () -> database.getSchema().bulkChange(() -> {
      database.getSchema().dropType("Doomed");
      database.getSchema().getType("Other").rename("Doomed");
      moved.add(CrashImages.now(database));
    }), DROP_POINTS);

    assertThat(CrashImages.describe(moved.getFirst())).isEqualTo(plain);
    // Before the manifest, after it, after the save of the drop, and after at least one deletion
    assertThat(images).hasSizeGreaterThanOrEqualTo(4);
    for (int i = 0; i < images.size(); i++) {
      final String description = CrashImages.describe(images.get(i));
      if (i < 2)
        assertThat(description).as("image %d", i).isEqualTo(before);
      else
        assertThat(description).as("image %d", i).doesNotContain("type Doomed").contains(recordsLine(before, "Other"));
    }

    // What was linked to the dropped type has links to nothing left, as after any drop: not what the integrity check is here for
    if (kind == Kind.VERTEX)
      database.getSchema().dropType("LinkOfDoomed");
    else if (kind == Kind.EDGE)
      database.getSchema().dropType("EndOfDoomed");

    assertThat(database.getSchema().existsType("Other")).isFalse();
    reopenDatabase();
    assertThat(CrashImages.scanCount(database, "Doomed")).isEqualTo(10);
    assertThat(filesOf("Other")).isEmpty();
  }

  @Tag("slow")
  @ParameterizedTest
  @ValueSource(strings = { FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, FailPoints.SCHEMA_AFTER_DROP_MANIFEST,
      FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, FailPoints.SCHEMA_AFTER_FILE_DELETED })
  void aKillDuringDropTypeRecovers(final String point) throws Exception {
    createOld();
    final String before = CrashImages.describe(CrashImages.now(database));
    final Path killed = CrashImages.now(database);
    database.getSchema().dropType("Doomed");
    final String after = CrashImages.describe(CrashImages.now(database));

    final CrashingChildJvm.Result child = CrashingChildJvm.run(DropAndRecreateTypeCrashTest.class, 120, killed.toString(), point);

    assertThat(child.exitCode()).as(child.output()).isEqualTo(FailPoints.HALT_EXIT_CODE);
    final boolean published = !point.equals(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST) && !point.equals(
        FailPoints.SCHEMA_AFTER_DROP_MANIFEST);
    assertThat(CrashImages.describe(killed)).isEqualTo(published ? after : before);
  }

  /** The child of {@link #aKillDuringDropTypeRecovers}: the database, and the point of the drop it dies at. */
  public static void main(final String[] args) {
    try (final DatabaseFactory factory = new DatabaseFactory(args[0]); final Database db = factory.open()) {
      FailPoints.arm(args[1], FailPoints.HALT);
      db.getSchema().dropType("Doomed");
    }
  }

  /** On a copy of the same database, so the file ids and the names of the indexes are the same. */
  private static String describeACrashInAPlainRename(final Path base) {
    try (final DatabaseFactory factory = new DatabaseFactory(base.toString()); final Database db = factory.open()) {
      db.getSchema().dropType("Doomed");
      final List<Path> moved = new ArrayList<>();
      db.getSchema().bulkChange(() -> {
        db.getSchema().getType("Other").rename("Doomed");
        moved.add(CrashImages.now(db));
      });
      return CrashImages.describe(moved.getFirst());
    }
  }

  private static String recordsLine(final String description, final String typeName) {
    return description.lines().filter(line -> line.startsWith("type " + typeName + " ")).findFirst().orElseThrow();
  }

  private void assertEveryImageIsOldOrNew(final List<Path> images) {
    assertThat(images).hasSizeGreaterThan(DROP_POINTS.length);
    final List<String> states = images.stream().map(DropAndRecreateTypeCrashTest::stateOf).toList();
    assertThat(states.getFirst()).isEqualTo("old " + RECORDS);
    assertThat(states).allMatch(state -> List.of("old " + RECORDS, "absent", "new 0", "new 1").contains(state));
  }

  /** Which of the two types the image opens with, told by the property only one of them has, and how many records it holds. */
  private static String stateOf(final Path image) {
    try (final DatabaseFactory factory = new DatabaseFactory(image.toString()); final Database db = factory.open()) {
      assertThat(image.resolve(DroppedFilesManifest.FILE_NAME)).doesNotExist();
      if (!db.getSchema().existsType("Doomed"))
        return "absent";

      final long records = CrashImages.scanCount(db, "Doomed");
      final boolean old = db.getSchema().getType("Doomed").existsProperty("id");
      if (old) {
        final IndexInternal index = (IndexInternal) db.getSchema().getIndexByName("Doomed[id]");
        assertThat(index.isValid()).isTrue();
        assertThat(index.countEntries()).isEqualTo(records);
      }
      return (old ? "old " : "new ") + records;
    }
  }

  private void createOld() {
    database.getSchema().buildDocumentType().withName("Doomed").withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
    database.getSchema().getType("Doomed").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    database.transaction(() -> insert("Doomed", RECORDS));
  }

  private void createNew() {
    database.getSchema().buildDocumentType().withName("Doomed").withTotalBuckets(2).create().createProperty("fresh", Type.INTEGER);
  }

  private void insertNew() {
    database.newDocument("Doomed").set("fresh", 1).save();
  }

  private void create(final String typeName, final Kind kind, final int records) {
    final Schema schema = database.getSchema();
    switch (kind) {
    case DOCUMENT -> {
      schema.buildDocumentType().withName(typeName).withTotalBuckets(2).create().createProperty("id", Type.INTEGER);
      schema.getType(typeName).createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.transaction(() -> insert(typeName, records));
    }
    case VERTEX -> {
      schema.buildVertexType().withName(typeName).withTotalBuckets(2).create();
      schema.createEdgeType("LinkOf" + typeName);
      insertChain(typeName, "LinkOf" + typeName, records);
    }
    case EDGE -> {
      schema.buildEdgeType().withName(typeName).withTotalBuckets(2).create();
      schema.createVertexType("EndOf" + typeName);
      insertChain("EndOf" + typeName, typeName, records);
    }
    }
  }

  /** A ring, so there are as many edges as vertices. */
  private void insertChain(final String vertexType, final String edgeType, final int count) {
    database.transaction(() -> {
      final MutableVertex first = database.newVertex(vertexType).set("id", 0).save();
      MutableVertex previous = first;
      for (int i = 1; i < count; i++) {
        final MutableVertex next = database.newVertex(vertexType).set("id", i).save();
        previous.newEdge(edgeType, next);
        previous = next;
      }
      previous.newEdge(edgeType, first);
    });
  }

  private void insert(final String typeName, final int count) {
    for (int i = 0; i < count; i++)
      database.newDocument(typeName).set("id", i).save();
  }

  private void insertSamples(final String field, final int count) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.command("sql", "INSERT INTO Doomed SET ts = ?, sensor = ?, " + field + " = ?", 1_000L * (i + 1), "s" + i % 5, (double) i)
            .close();
    });
  }

  private void compact() {
    try {
      ((LocalTimeSeriesType) database.getSchema().getType("Doomed")).getEngine().compactAll();
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private List<String> filesOf(final String prefix) {
    return CrashImages.files(databasePath()).stream().filter(name -> name.startsWith(prefix)).toList();
  }

  private Path databasePath() {
    return Path.of(getDatabasePath()).toAbsolutePath().normalize();
  }
}
