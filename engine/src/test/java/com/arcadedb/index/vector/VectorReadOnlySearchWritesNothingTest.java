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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A database opened {@code READ_ONLY} never builds a vector graph: it searches the saved graph when it can, and compares the
 * query with every vector when it cannot. No file of the database directory is created, changed or deleted (issue #15517).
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
  void deferredGraphIsNotBuiltAndTheSearchIsExact() {
    final Path path = tempDir.resolve("deferred");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\"");
      }

      assertExactSearchWithoutABuild(factory, path, 0);
    }
  }

  @Test
  void productQuantizedGraphWithDeletionsIsNotRebuilt() {
    final Path path = tempDir.resolve("product");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\", \"pqClusters\": 16");
        vectorIndex(db).buildVectorGraphNow();
        // A DELETION LEAVES THE PERSISTED GRAPH AND ITS PQ CODES UNUSABLE ON THE NEXT OPEN
        db.transaction(() -> db.command("sql", "DELETE FROM Doc WHERE id = 0"));
      }
      assertThat(hashes(path).keySet()).anyMatch(name -> name.endsWith("." + LSMVectorIndexPQFile.FILE_EXT));

      assertExactSearchWithoutABuild(factory, path, 1);
    }
  }

  @Test
  void savedGraphIsUsedWhenOnlyThePQFileIsMissing() throws IOException {
    final Path path = tempDir.resolve("nopq");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      final RID target;
      try (final Database db = factory.create()) {
        target = populate(db, "\"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\", \"pqClusters\": 16");
        vectorIndex(db).buildVectorGraphNow();
      }
      for (final String name : hashes(path).keySet())
        if (name.endsWith("." + LSMVectorIndexPQFile.FILE_EXT))
          Files.delete(path.resolve(name));

      final Map<String, String> before = hashes(path);
      severe.clear();
      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        final LSMVectorIndex index = vectorIndex(db);
        assertThat(index.findNeighborsFromVector(vectorOf(NUM_VECTORS / 2), 10, 200)).extracting(Pair::getFirst).contains(target);
        assertThat(index.isWarm()).as("the saved graph is loaded").isTrue();
        assertThat(index.getStats().get("rebuildSnapshotGeneration")).isEqualTo(0L);
      }
      assertThat(hashes(path)).isEqualTo(before);
      assertThat(severe).isEmpty();
    }
  }

  @Test
  void staleGraphIsReusedAndNeverRebuilt() {
    final Path path = tempDir.resolve("stale");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      final int added = 200;
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\"");
        vectorIndex(db).buildVectorGraphNow();
        // ADDED AFTER THE PERSISTED GRAPH: THE REOPEN REUSES THE GRAPH AS A PREFIX AND SCANS THE REST
        db.transaction(() -> {
          for (int i = NUM_VECTORS; i < NUM_VECTORS + added; i++)
            db.newDocument("Doc").set("id", i).set("vector", vectorOf(i)).save();
        });
      }

      final Map<String, String> before = hashes(path);
      severe.clear();
      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        // LOW ENOUGH FOR THE GAP TO ASK FOR A REBUILD
        db.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 10);
        final LSMVectorIndex index = vectorIndex(db);
        final float[] query = vectorOf(NUM_VECTORS + added - 1);
        for (int i = 0; i < 3; i++)
          assertThat(ids(db, index.findNeighborsFromVector(query, 1, 200))).containsExactly(NUM_VECTORS + added - 1);
        assertThat(index.getStats().get("rebuildSnapshotGeneration")).isEqualTo(0L);
      }
      assertThat(hashes(path)).isEqualTo(before);
      assertThat(severe).isEmpty();
    }
  }

  @Test
  void everySearchEntryPointAnswersWithoutAGraph() {
    final Path path = tempDir.resolve("entrypoints");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      final RID target;
      try (final Database db = factory.create()) {
        target = populate(db, "\"similarity\": \"EUCLIDEAN\"");
      }

      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        final LSMVectorIndex index = vectorIndex(db);
        final float[] query = vectorOf(NUM_VECTORS / 2);

        assertThat(index.get(new Object[] { query }, 1).next().getIdentity()).isEqualTo(target);
        assertThat(index.findNeighborsFromVectorApproximate(query, 1, null)).extracting(Pair::getFirst).containsExactly(target);
        assertThat(index.findNeighborsFromVectorGrouped(query, 3, 2, 200, null, rid -> rid.getPosition() % 3)).hasSize(6)
            .extracting(Pair::getFirst).startsWith(target);
        assertThat(index.findNeighborsFromVector(query, 5, 200, Set.of(target))).extracting(Pair::getFirst).containsExactly(target);
        assertThat(index.getStats().get("rebuildSnapshotGeneration")).isEqualTo(0L);
      }
    }
  }

  @Test
  void explicitBuildIsRefused() {
    final Path path = tempDir.resolve("explicit");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\"");
      }

      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        assertThatThrownBy(() -> vectorIndex(db).buildVectorGraphNow()).hasStackTraceContaining("read-only");
      }
    }
  }

  @Test
  void legacyPQFileIsReadInPlaceAndNotMigrated() throws IOException {
    assertLegacyPQFileIsReadInPlace(tempDir.resolve("legacypq"));
  }

  // THE LEGACY NAME IS THE FILE NAME UP TO ITS FIRST DOT: A DOT IN A DIRECTORY OF THE PATH DOES NOT COUNT (issue #15616)
  @Test
  void legacyPQFileIsFoundUnderADirectoryWithADotInItsName() throws IOException {
    assertLegacyPQFileIsReadInPlace(tempDir.resolve("case.2026").resolve("legacypq"));
  }

  private void assertLegacyPQFileIsReadInPlace(final Path path) throws IOException {
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\", \"pqClusters\": 16");
        vectorIndex(db).buildVectorGraphNow();
      }
      final String canonical = hashes(path).keySet().stream().filter(name -> name.endsWith("." + LSMVectorIndexPQFile.FILE_EXT))
          .findFirst().orElseThrow();
      final String legacy = canonical.substring(0, canonical.indexOf('.')) + "." + LSMVectorIndexPQFile.FILE_EXT;
      Files.move(path.resolve(canonical), path.resolve(legacy));

      final Map<String, String> before = hashes(path);
      severe.clear();
      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        assertThat(vectorIndex(db).isPQSearchAvailable()).as("the PQ codes are read from the legacy file").isTrue();
        assertThat(vectorIndex(db).findNeighborsFromVectorApproximate(vectorOf(NUM_VECTORS / 2), 10, null)).hasSize(10);
      }
      assertThat(hashes(path)).isEqualTo(before).containsKey(legacy).doesNotContainKey(canonical);
      assertThat(severe).isEmpty();
    }
  }

  @Test
  void groupedScanOffersTheNearestRowsFirstAndHonorsTheDistanceBound() {
    final Path path = tempDir.resolve("grouped");
    try (final DatabaseFactory factory = new DatabaseFactory(path.toString())) {
      try (final Database db = factory.create()) {
        populate(db, "\"similarity\": \"EUCLIDEAN\"");
      }

      try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
        final LSMVectorIndex index = vectorIndex(db);
        final float[] query = vectorOf(NUM_VECTORS / 2);
        final Function<RID, Object> group = rid -> ((Document) db.lookupByRID(rid, true)).getInteger("id") % 3;
        final List<Integer> nearest = nearestIds(query, 0, NUM_VECTORS);

        // EVERY GROUP FILLS ONLY AFTER MOST OF THE ROWS ARE OFFERED
        final List<Pair<RID, Float>> all = index.findNeighborsFromVectorGrouped(query, 3, 400, 200, null, group);
        assertThat(ids(db, all)).containsExactlyInAnyOrderElementsOf(nearest);
        assertThat(all).extracting(Pair::getSecond).isSorted();

        final float bound = all.get(30).getSecond();
        assertThat(ids(db, index.findNeighborsFromVectorForGroups(query, Set.of(0, 1), 400, 200, null, group, bound)))
            .containsExactlyElementsOf(nearest.subList(0, 30).stream().filter(id -> id % 3 != 2).toList());
      }
    }
  }

  /** No graph is built, nothing is written, and the answer is the one of a comparison with every vector. */
  private void assertExactSearchWithoutABuild(final DatabaseFactory factory, final Path path, final int firstId) {
    final Map<String, String> before = hashes(path);
    severe.clear();

    try (final Database db = factory.open(ComponentFile.MODE.READ_ONLY)) {
      final LSMVectorIndex index = vectorIndex(db);
      final float[] query = vectorOf(NUM_VECTORS / 2);
      final List<Integer> expected = nearestIds(query, firstId, 10);
      for (int i = 0; i < 3; i++)
        assertThat(ids(db, index.findNeighborsFromVector(query, 10, 200))).containsExactlyElementsOf(expected);
      assertThat(index.getStats().get("rebuildSnapshotGeneration")).as("no graph is built").isEqualTo(0L);
      assertThat(index.isWarm()).as("no graph is held in memory").isFalse();
    }

    assertThat(hashes(path)).isEqualTo(before);
    assertThat(severe).isEmpty();
  }

  private static List<Integer> ids(final Database db, final List<Pair<RID, Float>> hits) {
    return hits.stream().map(hit -> ((Document) db.lookupByRID(hit.getFirst(), true)).getInteger("id")).toList();
  }

  private static List<Integer> nearestIds(final float[] query, final int firstId, final int k) {
    final List<Pair<Integer, Double>> distances = new ArrayList<>();
    for (int id = firstId; id < NUM_VECTORS; id++) {
      final float[] vector = vectorOf(id);
      double sum = 0;
      for (int d = 0; d < DIMENSIONS; d++)
        sum += (vector[d] - query[d]) * (vector[d] - query[d]);
      distances.add(new Pair<>(id, sum));
    }
    distances.sort(Comparator.comparing(Pair::getSecond));
    return distances.stream().limit(k).map(Pair::getFirst).toList();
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
