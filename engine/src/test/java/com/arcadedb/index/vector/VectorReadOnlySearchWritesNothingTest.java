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
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.log.DefaultLogger;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Level;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A database opened {@code READ_ONLY} builds a missing or unusable vector graph in memory only: no file of the database
 * directory is created, changed or deleted by a search or by the close (issue #15517).
 */
class VectorReadOnlySearchWritesNothingTest {
  private static final int DIMENSIONS  = 16;
  // AT OR ABOVE LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE, SO close() DEFERS THE BUILD INSTEAD OF RUNNING IT
  private static final int NUM_VECTORS = 1_200;

  @TempDir
  Path tempDir;

  private final List<String> severe = new CopyOnWriteArrayList<>();
  private       Logger       previousLogger;

  @BeforeEach
  void captureSevereLogs() {
    previousLogger = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new DefaultLogger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
          final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
          final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        capture(level, message);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        capture(level, message);
      }

      private void capture(final Level level, final String message) {
        if (level == Level.SEVERE)
          severe.add(message);
      }
    });
  }

  @AfterEach
  void restoreLogger() {
    LogManager.instance().setLogger(previousLogger);
  }

  @Test
  void searchOfADeferredGraphWritesNothing() {
    final Path path = tempDir.resolve("deferred");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      final RID target;
      try (final Database db = factory.create()) {
        target = populate(db, "\"similarity\": \"EUCLIDEAN\"");
      }

      assertReadOnlySearchWritesNothing(factory, path, target);
    }
  }

  @Test
  void rebuildOfAProductQuantizedGraphKeepsTheFilesOnDisk() {
    final Path path = tempDir.resolve("product");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      final RID target;
      try (final Database db = factory.create()) {
        target = populate(db, "\"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\", \"pqClusters\": 16");
        vectorIndex(db).buildVectorGraphNow();
        // A DELETION LEAVES THE PERSISTED GRAPH AND ITS PQ CODES UNUSABLE ON THE NEXT OPEN: BOTH ARE BUILT AGAIN
        db.transaction(() -> db.command("sql", "DELETE FROM Doc WHERE id = 0"));
      }
      assertThat(hashes(path).keySet()).anyMatch(name -> name.endsWith("." + LSMVectorIndexPQFile.FILE_EXT));

      assertReadOnlySearchWritesNothing(factory, path, target);
    }
  }

  @Test
  void searchOfAStaleGraphWritesNothing() {
    final Path path = tempDir.resolve("stale");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      final RID added;
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\"");
        vectorIndex(db).buildVectorGraphNow();
        // ADDED AFTER THE PERSISTED GRAPH: THE REOPEN REUSES THE GRAPH AS A PREFIX AND SCANS THE REST
        final RID[] rid = new RID[1];
        db.transaction(
            () -> rid[0] = db.newDocument("Doc").set("id", NUM_VECTORS).set("vector", vectorOf(NUM_VECTORS)).save().getIdentity());
        added = rid[0];
      }

      final Map<String, String> before = hashes(path);
      severe.clear();
      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        assertThat(vectorIndex(db).findNeighborsFromVector(vectorOf(NUM_VECTORS), 1, 200)).extracting(Pair::getFirst)
            .containsExactly(added);
      }
      assertThat(hashes(path)).isEqualTo(before);
      assertThat(severe).isEmpty();
    }
  }

  private void assertReadOnlySearchWritesNothing(final DatabaseFactory factory, final Path path, final RID target) {
    final Map<String, String> before = hashes(path);
    severe.clear();

    try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
      final LSMVectorIndex index = vectorIndex(db);
      for (int i = 0; i < 3; i++) {
        final List<Pair<RID, Float>> hits = index.findNeighborsFromVector(vectorOf(NUM_VECTORS / 2), 10, 200);
        assertThat(hits).hasSize(10);
        assertThat(hits).extracting(Pair::getFirst).contains(target);
      }
      assertThat(index.getStats().get("rebuildSnapshotGeneration")).as("the graph is built once, not once per search")
          .isEqualTo(1L);
    }

    assertThat(hashes(path)).isEqualTo(before);
    assertThat(severe).isEmpty();
  }

  /** Returns the record whose vector is {@code vectorOf(NUM_VECTORS / 2)}. */
  private static RID populate(final Database db, final String metadata) {
    db.transaction(() -> {
      final var type = db.getSchema().createDocumentType("Doc", 1);
      type.createProperty("id", Type.INTEGER);
      type.createProperty("vector", Type.ARRAY_OF_FLOATS);
      db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS + ", " + metadata + " }");
    });
    final RID[] target = new RID[1];
    db.transaction(() -> {
      for (int i = 0; i < NUM_VECTORS; i++) {
        final RID rid = db.newDocument("Doc").set("id", i).set("vector", vectorOf(i)).save().getIdentity();
        if (i == NUM_VECTORS / 2)
          target[0] = rid;
      }
    });
    return target[0];
  }

  private static float[] vectorOf(final int id) {
    final Random random = new Random(id);
    final float[] vector = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] = random.nextFloat();
    return vector;
  }

  private static LSMVectorIndex vectorIndex(final Database db) {
    return (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector").getIndexesOnBuckets()[0];
  }

  private static Map<String, String> hashes(final Path directory) {
    try (final Stream<Path> files = Files.walk(directory)) {
      final Map<String, String> hashes = new TreeMap<>();
      for (final Path file : files.filter(Files::isRegularFile).toList())
        hashes.put(directory.relativize(file).toString(),
            HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file))));
      return hashes;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    } catch (final NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
