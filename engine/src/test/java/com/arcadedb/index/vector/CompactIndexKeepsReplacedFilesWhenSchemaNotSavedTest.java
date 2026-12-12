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
package com.arcadedb.index.vector;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for #15351: {@code COMPACT INDEX} on an {@code LSM_VECTOR} index swaps the data file for a new one and persists the
 * swap in the schema. That save logged a failure and returned, and returned without writing when it was postponed, and the
 * compaction went on to drop the replaced data file (and to move the {@code .vecpq} after the new one). The schema on disk still
 * named the dropped file, so a crash before the next schema save reopened the index on a file that was gone.
 * <p>
 * The save is postponed here the way a multiple update postpones it, the database is then killed before anything else writes the
 * schema, and the reopen must find the index on the file the schema on disk names, with its PQ, complete and searchable.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Tag("vector")
class CompactIndexKeepsReplacedFilesWhenSchemaNotSavedTest {
  private static final int    DIMENSIONS  = 32;
  private static final int    NUM_VECTORS = 1_000;
  private static final String DB_PATH     = "./target/databases/CompactIndexKeepsReplacedFilesWhenSchemaNotSavedTest";

  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void aCrashAfterACompactionWhoseSchemaSaveWasNotWrittenReopensTheIndexOnTheOldDataFile() throws Exception {
    compactWithThePostponedSchemaSaveThenReopen(true);
  }

  @Test
  void theCloseWritesTheSwapTheCompactionCouldNotSaveAndTheReopenUsesTheCompactedFile() throws Exception {
    compactWithThePostponedSchemaSaveThenReopen(false);
  }

  private void compactWithThePostponedSchemaSaveThenReopen(final boolean crash) throws Exception {
    FileUtils.deleteRecursively(new File(DB_PATH));
    final Random rng = new Random(15351);

    final List<String> dataFilesBefore;
    final List<String> pqFilesBefore;
    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
      final Database db = factory.create();
      db.transaction(() -> {
        final DocumentType t = db.getSchema().createDocumentType("Doc");
        t.createProperty("id", Type.INTEGER);
        t.createProperty("embedding", Type.ARRAY_OF_FLOATS);
        for (int i = 0; i < NUM_VECTORS; i++)
          db.newDocument("Doc").set("id", i).set("embedding", randomVector(rng)).save();
      });
      db.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA "
          + "{ \"dimensions\": " + DIMENSIONS + ", \"similarity\": \"COSINE\", \"quantization\": \"PRODUCT\", "
          + "\"pqSubspaces\": 8, \"pqClusters\": 16 }");
      waitForGraph(vectorIndex(db));

      dataFilesBefore = filesWithExtension(LSMVectorIndexMutable.FILE_EXT);
      pqFilesBefore = filesWithExtension(LSMVectorIndexPQFile.FILE_EXT);
      assertThat(dataFilesBefore).as("the index has one data file before the compaction").hasSize(1);
      assertThat(pqFilesBefore).as("the index persisted its PQ before the compaction, or this test proves nothing").hasSize(1);

      // Every schema save of the compaction is postponed, as during a multiple update: the schema on disk keeps naming the old
      // data file
      final LocalSchema schema = (LocalSchema) db.getSchema().getEmbedded();
      setMultipleUpdate(schema, true);
      try {
        db.command("sql", "COMPACT INDEX `Doc[embedding]`");
      } finally {
        setMultipleUpdate(schema, false);
      }

      assertThat(filesWithExtension(LSMVectorIndexMutable.FILE_EXT))
          .as("the data file the schema on disk still names must not be dropped")
          .containsAll(dataFilesBefore);
      assertThat(filesWithExtension(LSMVectorIndexPQFile.FILE_EXT))
          .as("the PQ named after the data file the schema on disk still names must stay where an open looks for it")
          .containsAll(pqFilesBefore);

      if (crash)
        // Crash before anything else writes the schema
        ((DatabaseInternal) db).kill();
      else
        assertThat(schema.isDirty()).as("the swap the compaction could not save is left for the next save to write").isTrue();
      // A clean close writes the dirty schema, which names the compacted file
      db.close();
    }

    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
      final Database db = factory.open();
      try {
        final LSMVectorIndex lsm = vectorIndex(db);
        assertThat(lsm.countEntries()).as("the reopened index lost vectors").isEqualTo(NUM_VECTORS);
        try (final ResultSet rs = db.query("sql", "SELECT expand(vector.neighbors('Doc[embedding]', ?, 5))",
            (Object) randomVector(rng))) {
          assertThat(rs.stream().count()).isEqualTo(5L);
        }
        assertThat(db.query("sql", "SELECT count(*) AS c FROM Doc").next().<Long>getProperty("c")).isEqualTo((long) NUM_VECTORS);
      } finally {
        db.drop();
      }
    }
  }

  private static void setMultipleUpdate(final LocalSchema schema, final boolean value) throws Exception {
    final Field field = LocalSchema.class.getDeclaredField("multipleUpdate");
    field.setAccessible(true);
    field.setBoolean(schema, value);
  }

  private static LSMVectorIndex vectorIndex(final Database db) {
    final TypeIndex idx = (TypeIndex) db.getSchema().getIndexByName("Doc[embedding]");
    return (LSMVectorIndex) idx.getIndexesOnBuckets()[0];
  }

  private static void waitForGraph(final LSMVectorIndex lsm) {
    for (int i = 0; i < 600 && lsm.getStats().get("graphNodeCount") == 0L; i++)
      try {
        Thread.sleep(50);
      } catch (final InterruptedException ignored) {
        break;
      }
    assertThat(lsm.getStats().get("graphNodeCount")).as("the graph of the index was never built").isGreaterThan(0L);
  }

  private static List<String> filesWithExtension(final String extension) {
    final List<String> names = new ArrayList<>();
    final String[] all = new File(DB_PATH).list();
    if (all != null)
      for (final String name : all)
        if (name.endsWith("." + extension))
          names.add(name);
    return names;
  }

  private static float[] randomVector(final Random rng) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = (float) rng.nextGaussian();
    return v;
  }
}
