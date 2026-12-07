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
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The product quantization of a PRODUCT index lives in a {@code .vecpq} file named after the index's data file. A compaction
 * replaces the data file by one under another name and the PQ handler went on writing under the old one, so the PQ the
 * compaction's rebuild persisted was never found by the next open: it rebuilt the graph and trained a new codebook for want
 * of it ({@code graphRebuildCount} 1 on the first reopen after {@code COMPACT INDEX}), and the file of the old name stayed on
 * the disk for good, which a {@code DROP INDEX} did not take either.
 * <p>
 * Pins the closed loop for a PRODUCT index: the PQ file follows the data file through {@code COMPACT INDEX}, the first reopen
 * reuses the graph and the PQ, and no {@code .vecpq} file of another name is left.
 */
@Tag("vector")
class CompactIndexKeepsProductQuantizationReusableTest {
  private static final int    DIMENSIONS  = 32;
  private static final int    NUM_VECTORS = 2_000;
  private static final String DB_PATH     = "./target/databases/CompactIndexKeepsProductQuantizationReusableTest";

  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void theProductQuantizationFollowsTheDataFileThroughACompaction() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    final Random rng = new Random(7);

    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH); final Database db = factory.create()) {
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
      waitForGraph(db);
      db.command("sql", "COMPACT INDEX `Doc[embedding]`");
      waitForGraph(db);
    }

    assertThat(orphanedProductQuantizationFiles())
        .as("COMPACT INDEX left a .vecpq whose data file is gone, and the PQ it wrote is not under the name of its data file")
        .isEmpty();
    assertThat(productQuantizationFiles()).as("the compaction persisted the PQ of its graph").hasSize(1);

    for (int open = 1; open <= 2; open++) {
      try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH); final Database db = factory.open()) {
        final TypeIndex idx = (TypeIndex) db.getSchema().getIndexByName("Doc[embedding]");
        final LSMVectorIndex lsm = (LSMVectorIndex) idx.getIndexesOnBuckets()[0];

        // A search loads the persisted graph and the PQ (or rebuilds them when the PQ is not found): without it the count
        // below could read 0 only because nothing has looked for the PQ yet
        try (final ResultSet rs = db.query("sql", "SELECT expand(vector.neighbors('Doc[embedding]', ?, 5))",
            (Object) randomVector(rng))) {
          assertThat(rs.stream().count()).as("open %d", open).isEqualTo(5L);
        }
        waitForGraph(db, lsm);

        assertThat(lsm.getStats().get("graphRebuildCount"))
            .as("open %d rebuilt the graph: the PQ the compaction persisted was not found under the name of the data file", open)
            .isEqualTo(0L);
      }
      assertThat(orphanedProductQuantizationFiles()).as("open %d", open).isEmpty();
    }

    try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH); final Database db = factory.open()) {
      db.command("sql", "DROP INDEX `Doc[embedding]`");
      assertThat(productQuantizationFiles()).as("DROP INDEX must take the PQ file of the index").isEmpty();
    }
  }

  private static void waitForGraph(final Database db) {
    final TypeIndex idx = (TypeIndex) db.getSchema().getIndexByName("Doc[embedding]");
    waitForGraph(db, (LSMVectorIndex) idx.getIndexesOnBuckets()[0]);
  }

  private static void waitForGraph(final Database db, final LSMVectorIndex lsm) {
    for (int i = 0; i < 600 && lsm.getStats().get("graphNodeCount") == 0L; i++)
      try { Thread.sleep(50); } catch (final InterruptedException ignored) { break; }
    assertThat(lsm.getStats().get("graphNodeCount")).as("the graph of the index was never built or loaded").isGreaterThan(0L);
  }

  private static List<String> productQuantizationFiles() {
    final List<String> names = new ArrayList<>();
    final String[] all = new File(DB_PATH).list();
    if (all != null)
      for (final String name : all)
        if (name.endsWith("." + LSMVectorIndexPQFile.FILE_EXT))
          names.add(name);
    return names;
  }

  /** The PQ files whose data file ({@code .lsmvecidx}) is not on the disk. */
  private static List<String> orphanedProductQuantizationFiles() {
    final List<String> orphans = new ArrayList<>();
    for (final String name : productQuantizationFiles())
      if (!new File(DB_PATH, name.substring(0, name.lastIndexOf('.'))).exists())
        orphans.add(name);
    return orphans;
  }

  private static float[] randomVector(final Random rng) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = (float) rng.nextGaussian();
    return v;
  }
}
