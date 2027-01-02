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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.CrashingChildJvm;
import com.arcadedb.schema.CrashImages;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A process death during {@code TRUNCATE TYPE} never loses an index definition (issue #14339): the definitions are kept in the schema
 * by the save that drops the indexes, and the next open creates the indexes again over the records that are still there. The remaining
 * records are not deleted.
 */
class TruncateTypeCrashTest extends TestHelper {
  private static final int RECORDS = 1_000;
  private static final int BATCH   = 100;

  /** An image, and the records it must still hold once it is opened. */
  private record Image(Path path, long records) {
  }

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    CrashImages.deleteAll();
  }

  @Test
  void everyImageOpensWithAllItsIndexes() {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);
    assertThat(before).hasSize(3);

    final List<Image> images = truncateTakingImages("TRUNCATE TYPE Doc", RECORDS);

    // after the drop, after every batch, after every index
    assertThat(images).hasSize(1 + RECORDS / BATCH + 3);
    for (final Image image : images)
      assertOpensWithEveryIndex(image, before, "Doc");

    assertThat(CrashImages.scanCount(database, "Doc")).isZero();
    assertThat(definitions(database)).isEqualTo(before);
    assertThat(schema(database).getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNull();
  }

  /** Issue #16249: the death comes before the flush thread wrote any page of the indexes created again, which only the WAL holds. */
  @Test
  void everyImageOpensWithAllItsIndexesWhenOnlyTheWalHoldsTheirPages() throws Exception {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);

    final List<Image> images = new ArrayList<>();
    ((DatabaseInternal) database).getPageManager()
        .suspendFlushAndExecute(database, () -> images.addAll(truncateTakingImages("TRUNCATE TYPE Doc", RECORDS)));

    assertThat(images).hasSize(1 + RECORDS / BATCH + 3);
    for (final Image image : images)
      assertOpensWithEveryIndex(image, before, "Doc");
  }

  @Test
  void everyImageOfAPolymorphicTruncateOpensWithTheIndexOfTheGrandchild() {
    final Schema schema = database.getSchema();
    schema.createDocumentType("Root");
    schema.buildDocumentType().withName("Child").withSuperType("Root").create();
    final DocumentType grandchild = schema.buildDocumentType().withName("GrandChild").withSuperType("Child").create();
    grandchild.createProperty("id", Type.INTEGER);
    grandchild.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    database.transaction(() -> {
      for (int i = 0; i < 300; i++)
        database.newDocument("Root").set("n", i).save();
      for (int i = 0; i < 300; i++)
        database.newDocument("Child").set("n", i).save();
      for (int i = 0; i < 400; i++)
        database.newDocument("GrandChild").set("id", i).save();
    });
    final Map<String, Map<String, Object>> before = definitions(database);
    assertThat(before).containsOnlyKeys("GrandChild[id]");

    final List<Image> images = truncateTakingImages("TRUNCATE TYPE Root POLYMORPHIC", RECORDS);

    assertThat(images).hasSize(1 + RECORDS / BATCH + 1);
    for (final Image image : images)
      assertOpensWithEveryIndex(image, before, "Root", "Child", "GrandChild");
  }

  @Test
  void aTruncateThatFailsAndRunsAgainHasOneIndexPerDefinition() {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);
    database.getConfiguration().setValue(GlobalConfiguration.TRUNCATE_BATCH_SIZE, BATCH);

    final AtomicInteger deletes = new AtomicInteger();
    final BeforeRecordDeleteListener refuse500th = (final Record record) -> {
      if (deletes.incrementAndGet() == 500)
        throw new IllegalStateException("the 500th delete is refused");
      return true;
    };
    database.getSchema().getType("Doc").getEvents().registerListener(refuse500th);
    try {
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE TYPE Doc").close()).hasMessageContaining("the 500th delete is refused");
    } finally {
      database.getSchema().getType("Doc").getEvents().unregisterListener(refuse500th);
    }

    // four batches committed, the fifth rolled back
    assertThat(CrashImages.scanCount(database, "Doc")).isEqualTo(RECORDS - 4 * BATCH);
    assertThat(definitions(database)).isEqualTo(before);
    assertThat(schema(database).getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNull();
    assertEveryRecordIsFound(database, before.keySet(), "Doc");

    database.command("sql", "TRUNCATE TYPE Doc").close();

    assertThat(CrashImages.scanCount(database, "Doc")).isZero();
    assertThat(definitions(database)).isEqualTo(before);
    assertThat(database.getSchema().getType("Doc").getAllIndexes(false)).hasSize(before.size());
    assertThat(schema(database).getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNull();
    assertADuplicateIsRefused(database, "Doc");

    reopenDatabase();
    assertThat(definitions(database)).isEqualTo(before);
  }

  @Tag("slow")
  @ParameterizedTest
  @ValueSource(strings = { FailPoints.TRUNCATE_AFTER_BATCH, FailPoints.TRUNCATE_AFTER_INDEX })
  void aKillDuringTruncateRecovers(final String point) throws Exception {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);
    final Path killed = CrashImages.now(database);

    final CrashingChildJvm.Result child = CrashingChildJvm.run(TruncateTypeCrashTest.class, 120, killed.toString(), point);

    assertThat(child.exitCode()).as(child.output()).isEqualTo(FailPoints.HALT_EXIT_CODE);
    assertOpensWithEveryIndex(new Image(killed, point.equals(FailPoints.TRUNCATE_AFTER_BATCH) ? RECORDS - BATCH : 0), before, "Doc");
  }

  /** The child of {@link #aKillDuringTruncateRecovers}: the database, and the point of the truncate it dies at. */
  public static void main(final String[] args) {
    try (final DatabaseFactory factory = new DatabaseFactory(args[0]); final Database db = factory.open()) {
      db.getConfiguration().setValue(GlobalConfiguration.TRUNCATE_BATCH_SIZE, BATCH);
      FailPoints.arm(args[1], FailPoints.HALT);
      db.command("sql", "TRUNCATE TYPE Doc").close();
    }
  }

  /**
   * Runs the truncate and takes an image after the drop of the indexes, after every batch and after every index, each with the
   * records it holds.
   */
  private List<Image> truncateTakingImages(final String truncate, final long records) {
    database.getConfiguration().setValue(GlobalConfiguration.TRUNCATE_BATCH_SIZE, BATCH);
    final List<Image> images = new ArrayList<>();
    final AtomicBoolean dropped = new AtomicBoolean();
    final AtomicInteger batches = new AtomicInteger();
    // the drop is the first save that deletes files: a later one belongs to the rebuild
    FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
      if (dropped.compareAndSet(false, true))
        images.add(new Image(CrashImages.now(database), records));
    });
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH,
        point -> images.add(new Image(CrashImages.now(database), records - (long) BATCH * batches.incrementAndGet())));
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_INDEX, point -> images.add(new Image(CrashImages.now(database), 0)));
    try {
      database.command("sql", truncate).close();
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(dropped.get()).isTrue();
    return images;
  }

  private static void assertOpensWithEveryIndex(final Image image, final Map<String, Map<String, Object>> before,
      final String... typeNames) {
    try (final DatabaseFactory factory = new DatabaseFactory(image.path().toString()); final Database db = factory.open()) {
      assertThat(schema(db).getExtension(LocalSchema.PENDING_INDEX_REBUILD)).as("image %s", image).isNull();
      long records = 0;
      for (final String typeName : typeNames)
        records += CrashImages.scanCount(db, typeName);
      assertThat(records).as("the remaining records of image %s are all there", image).isEqualTo(image.records());
      assertThat(definitions(db)).as("image %s", image).isEqualTo(before);
      assertEveryRecordIsFound(db, before.keySet(), typeNames);
      assertADuplicateIsRefused(db, ((TypeIndex) db.getSchema().getIndexByName(uniqueIndex(db, before))).getTypeName());
    }
  }

  /** Every index is valid, and finds each record of its type by its key, and nothing else. */
  private static void assertEveryRecordIsFound(final Database db, final Iterable<String> indexNames, final String... typeNames) {
    for (final String indexName : indexNames) {
      final TypeIndex index = (TypeIndex) db.getSchema().getIndexByName(indexName);
      assertThat(index.isValid()).as(indexName).isTrue();
      long found = 0;
      for (final Iterator<Record> it = db.iterateType(index.getTypeName(), false); it.hasNext(); ) {
        final Document record = it.next().asDocument();
        final Object[] keys = index.getPropertyNames().stream().map(record::get).toArray();
        boolean hit = false;
        for (final Iterator<Identifiable> hits = index.get(keys); hits.hasNext(); )
          if (hits.next().getIdentity().equals(record.getIdentity()))
            hit = true;
        assertThat(hit).as("%s finds %s", indexName, record.getIdentity()).isTrue();
        ++found;
      }
      assertThat(index.countEntries()).as("%s has one entry per record", indexName).isEqualTo(found);
    }
  }

  private static String uniqueIndex(final Database db, final Map<String, Map<String, Object>> definitions) {
    for (final String name : definitions.keySet())
      if (db.getSchema().getIndexByName(name).isUnique())
        return name;
    throw new IllegalStateException("no unique index in " + definitions.keySet());
  }

  /** A key already there, or one written twice, is refused by the unique index. */
  static void assertADuplicateIsRefused(final Database db, final String typeName) {
    final Iterator<Record> existing = db.iterateType(typeName, false);
    final boolean empty = !existing.hasNext();
    final int key = empty ? 123_456 : existing.next().asDocument().getInteger("id");
    if (empty)
      db.transaction(() -> db.newDocument(typeName).set("id", key).save());
    assertThatThrownBy(() -> db.transaction(() -> db.newDocument(typeName).set("id", key).save()))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  /** A UNIQUE, a FULL_TEXT and a HASH index, and {@link #RECORDS} records. */
  static void createIndexedType(final Database db, final String typeName) {
    final DocumentType type = db.getSchema().createDocumentType(typeName);
    type.createProperty("id", Type.INTEGER);
    type.createProperty("text", Type.STRING);
    type.createProperty("code", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    type.createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "text");
    type.createTypeIndex(Schema.INDEX_TYPE.HASH, false, "code");
    db.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        db.newDocument(typeName).set("id", i, "text", "t" + i, "code", "c" + i).save();
    });
  }

  /** Every type index of the database, by name, as the definition it would be created again from. */
  static Map<String, Map<String, Object>> definitions(final Database db) {
    final Map<String, Map<String, Object>> definitions = new TreeMap<>();
    for (final Index index : db.getSchema().getIndexes())
      if (index instanceof TypeIndex typeIndex)
        definitions.put(typeIndex.getName(), PendingIndexRebuild.of(typeIndex).toJSON().toMap());
    return definitions;
  }

  static LocalSchema schema(final Database db) {
    return db.getSchema().getEmbedded();
  }
}
