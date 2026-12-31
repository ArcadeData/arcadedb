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
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The manifest ({@code .vecgraphfp}) and the ordinal map ({@code .vecordmap}) of a vector graph are plain files named after
 * the {@code .vecgraph} component, which no component owns. {@code COMPACT INDEX} and {@code REBUILD INDEX} replace the graph
 * file by one under the new name of the index and dropped the replaced component only, so every compaction left the manifest
 * and the ordinal map of the graph it replaced behind, and neither {@code DROP INDEX} (it knows the current graph file only)
 * nor a reopen removed them.
 * <p>
 * Invariant pinned here: after any number of compactions, a rebuild and a drop, every side file on disk belongs to a
 * {@code .vecgraph} file that is still on disk, and a dropped index leaves none.
 */
@Tag("vector")
class CompactIndexLeavesNoGraphSideFilesTest {
  private static final int    DIMENSIONS  = 16;
  private static final int    NUM_VECTORS = 2_000;
  private static final String DB_PATH     = "./target/databases/CompactIndexLeavesNoGraphSideFilesTest";

  @AfterEach
  void cleanUp() {
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void compactionRebuildAndDropLeaveNoSideFileOfAReplacedGraph() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    final Random rng = new Random(7);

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
          + "{ \"dimensions\": " + DIMENSIONS + ", \"similarity\": \"COSINE\" }");

      // the first search builds and persists the graph with its manifest and ordinal map
      search(db, rng);
      assertThat(sideFiles()).as("the live graph writes its manifest").isNotEmpty();
      assertThat(orphanedSideFiles()).isEmpty();

      for (int round = 1; round <= 2; round++) {
        db.command("sql", "COMPACT INDEX `Doc[embedding]`");
        search(db, rng);
        assertThat(orphanedSideFiles()).as("side files of a graph that COMPACT INDEX replaced (round %d)", round).isEmpty();
      }

      db.command("sql", "REBUILD INDEX `Doc[embedding]`");
      search(db, rng);
      assertThat(orphanedSideFiles()).as("side files of a graph that REBUILD INDEX replaced").isEmpty();

      db.command("sql", "DROP INDEX `Doc[embedding]`");
      assertThat(sideFiles()).as("DROP INDEX must take every manifest and ordinal map of the index").isEmpty();
      db.close();
    }
  }

  private static void search(final Database db, final Random rng) {
    try (final ResultSet rs = db.query("sql", "SELECT FROM (SELECT expand(`vector.neighbors`('Doc[embedding]', :q, 5)))",
        Map.of("q", randomVector(rng)))) {
      int rows = 0;
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
      assertThat(rows).isEqualTo(5);
    }
  }

  private static List<String> sideFiles() {
    final List<String> names = new ArrayList<>();
    final String[] all = new File(DB_PATH).list();
    if (all != null)
      for (final String name : all)
        if (name.endsWith(".vecgraphfp") || name.endsWith(".vecordmap"))
          names.add(name);
    return names;
  }

  /** The side files whose {@code .vecgraph} file is gone. */
  private static List<String> orphanedSideFiles() {
    final List<String> orphans = new ArrayList<>();
    for (final String name : sideFiles()) {
      final String graph = name.substring(0, name.lastIndexOf('.'));
      if (!new File(DB_PATH, graph).exists())
        orphans.add(name);
    }
    return orphans;
  }

  private static float[] randomVector(final Random rng) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = (float) rng.nextGaussian();
    return v;
  }
}
