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

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import io.github.jbellis.jvector.disk.RandomAccessReader;
import io.github.jbellis.jvector.graph.disk.GraphIndexFormatFactory;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for #15575: the on-disk format of the JVector files of a vector index is chosen by ArcadeDB, never by the
 * JVector release it runs on.
 * <p>
 * The graph and PQ writers used to pass {@code OnDiskGraphIndex.CURRENT_VERSION}, so a JVector bump changed the format
 * of every file written after it. JVector 4.1 makes that format 7, which a JVector 4.0.x build refuses to open (no
 * rollback), and whose writer refuses a graph that does not report its similarity, which the graphs built on ArcadeDB's
 * own score providers do not (every graph write fails). Format 6 is read by 4.0.x and 4.1 alike, and records no
 * similarity, so pinning it keeps both the rollback and the writes working across the bump.
 * <p>
 * The assertions name 6 literally on purpose: raising the format drops the downgrade path to the JVector releases that
 * cannot read the new one, which is a decision to take with a release note, not a side effect of a dependency bump.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("vector")
class JVectorFormatVersionTest extends TestHelper {
  private static final int DIMENSIONS = 32;
  private static final int VECTORS    = 1_000;
  // The magic ProductQuantization.write() puts in front of its version since serialization version 3
  private static final int PQ_MAGIC   = 0x75EC4012;

  @Test
  void theFormatArcadeDbWritesIsOneJVectorStillWrites() {
    assertThat(LSMVectorIndexGraphFile.JVECTOR_FORMAT_VERSION)
        .as("the format JVector 4.0.x reads, so a database can be opened again by a release on JVector 4.0.x")
        .isEqualTo(6)
        .isLessThanOrEqualTo(OnDiskGraphIndex.CURRENT_VERSION);
  }

  @Test
  void aGraphWithoutQuantizationIsWrittenInThePinnedFormat() throws IOException {
    final LSMVectorIndex index = buildIndex("Plain", "");

    assertThat(graphFormatVersion(index)).isEqualTo(6);
    try (final OnDiskGraphIndex graph = index.getGraphFile().loadGraph()) {
      assertThat(graph.getIdUpperBound()).isEqualTo(VECTORS);
    }
  }

  @Test
  void aFusedPqGraphAndItsPqFileAreWrittenInThePinnedFormat() throws IOException {
    final LSMVectorIndex index = buildIndex("Fused", "\"quantization\": \"PRODUCT\", \"fusedPQ\": true, ");
    assertThat(index.isPQSearchAvailable()).as("the scenario needs a trained codebook").isTrue();

    try (final OnDiskGraphIndex graph = index.getGraphFile().loadGraph()) {
      assertThat(graph.getFeatureSet()).as("the scenario needs the fused PQ feature").contains(FeatureId.FUSED_PQ);
    }
    assertThat(graphFormatVersion(index)).isEqualTo(6);
    assertThat(pqFormatVersion("Fused")).isEqualTo(6);
  }

  @Test
  void aProductQuantizedIndexWritesItsPqFileInThePinnedFormat() throws IOException {
    final LSMVectorIndex index = buildIndex("Pq", "\"quantization\": \"PRODUCT\", ");
    assertThat(index.isPQSearchAvailable()).as("the scenario needs a trained codebook").isTrue();

    assertThat(graphFormatVersion(index)).isEqualTo(6);
    assertThat(pqFormatVersion("Pq")).isEqualTo(6);
  }

  private LSMVectorIndex buildIndex(final String type, final String extraMetadata) {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".embedding ARRAY_OF_FLOATS");
      database.command("sql", "CREATE INDEX ON " + type + " (embedding) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"EUCLIDEAN\", " + extraMetadata + "\"storeVectorsInGraph\": false, \"addHierarchy\": false }");
    });
    database.transaction(() -> {
      final Random random = new Random(15575L);
      for (int i = 0; i < VECTORS; i++) {
        final float[] v = new float[DIMENSIONS];
        for (int j = 0; j < DIMENSIONS; j++)
          v[j] = (float) random.nextGaussian();
        database.newDocument(type).set("embedding", v).save();
      }
    });
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(type + "[embedding]"))
        .getIndexesOnBuckets()[0];
    index.buildVectorGraphNow();
    return index;
  }

  /**
   * The version as a JVector reader detects it: the header the graph file starts with.
   */
  private int graphFormatVersion(final LSMVectorIndex index) throws IOException {
    final LSMVectorIndexGraphFile graphFile = index.getGraphFile();
    final long bytes = graphFile.getLastWrittenGraphBytes();
    assertThat(bytes).as("a graph was written").isGreaterThan(0L);
    try (final RandomAccessReader reader = new ArcadePageReaderSupplier((DatabaseInternal) database, graphFile.getFileId(),
        graphFile.getPageSize(), bytes, 0L).get()) {
      return GraphIndexFormatFactory.detectVersion(reader).getVersion();
    }
  }

  /**
   * The version ProductQuantization.write() puts after its magic, which is the first thing ProductQuantization.load() reads.
   */
  private int pqFormatVersion(final String type) throws IOException {
    final File[] pqFiles = new File(((DatabaseInternal) database).getDatabasePath()).listFiles(
        (dir, name) -> name.startsWith(type + "_") && name.endsWith("." + LSMVectorIndexPQFile.FILE_EXT));
    assertThat(pqFiles).as("the PQ file of type " + type).hasSize(1);
    try (final DataInputStream in = new DataInputStream(new FileInputStream(pqFiles[0]))) {
      assertThat(in.readInt()).as("PQ magic").isEqualTo(PQ_MAGIC);
      return in.readInt();
    }
  }
}
