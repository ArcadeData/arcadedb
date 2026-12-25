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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesShard;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.columnar.ColumnarStore;
import com.arcadedb.index.columnar.FacetOracle;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndex;
import com.arcadedb.index.sparsevector.RidScore;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Copies of a database directory taken while a statement runs, each one what a process killed at that moment would leave behind
 * (issue #14339). Nothing is flushed or closed for a copy, and each one is opened as the crashed database it is.
 */
public final class CrashImages {
  /** One directory per JVM: Surefire runs two of them in the same working directory, and {@link #deleteAll} deletes all of it. */
  private static final Path ROOT = Path.of("target", "crash-images", String.valueOf(ProcessHandle.current().pid()));

  private CrashImages() {
  }

  /** Runs {@code statement} and copies the directory of {@code db} every time it reaches one of {@code points}, in that order. */
  public static List<Path> take(final Database db, final Runnable statement, final String... points) {
    final List<Path> images = new ArrayList<>();
    try {
      for (final String point : points)
        FailPoints.arm(point, reached -> images.add(copy(db, reached)));
      statement.run();
    } finally {
      for (final String point : points)
        FailPoints.disarm(point);
    }
    return images;
  }

  /** The image of the database as it is now. */
  public static Path now(final Database db) {
    return copy(db, "now");
  }

  /**
   * Opens the image and tells what is in it: the schema, the records, the samples, what each index answers, and the files left on
   * disk after the open.
   */
  public static String describe(final Path image) {
    final StringBuilder description = new StringBuilder();
    try (final DatabaseFactory factory = new DatabaseFactory(image.toString()); final Database db = factory.open()) {
      final LocalSchema schema = (LocalSchema) db.getSchema().getEmbedded();

      final TreeSet<String> lines = new TreeSet<>();
      for (final DocumentType type : schema.getTypes()) {
        lines.add("type " + type.getName() + " " + type.getClass().getSimpleName() + " supers="
            + new TreeSet<>(type.getSuperTypes().stream().map(DocumentType::getName).toList()) + " buckets="
            + new TreeSet<>(type.getBuckets(false).stream().map(b -> b.getName()).toList()) + " records="
            + (type instanceof LocalTimeSeriesType ? "-" : scanCount(db, type.getName())));
        for (final Property property : type.getProperties())
          lines.add("property " + type.getName() + "." + property.getName() + " " + property.getType() + " external="
              + property.isExternal());
        if (type instanceof VertexType) {
          final long[] edges = new long[1];
          db.transaction(() -> db.scanType(type.getName(), false, record -> {
            edges[0] += record.asVertex().countEdges(Vertex.DIRECTION.BOTH, null);
            return true;
          }));
          lines.add("edges of " + type.getName() + " " + edges[0]);
        }
        if (type instanceof LocalTimeSeriesType timeSeries)
          describeSamples(timeSeries, lines);
      }
      for (final Index index : schema.getIndexes())
        lines.add("index " + index.getName() + " on " + index.getTypeName() + index.getPropertyNames() + " unique=" + index.isUnique()
            + " valid=" + ((IndexInternal) index).isValid() + " entries=" + index.countEntries()
            + (index instanceof TypeIndex typeIndex ? " buckets=" + typeIndex.countIndexesOnBuckets() + describeAnswers(db, typeIndex) : ""));
      for (final Bucket bucket : schema.getBuckets())
        lines.add("bucket " + bucket.getName());
      for (final MaterializedView view : schema.getMaterializedViews())
        lines.add("view " + view.getName());
      lines.forEach(line -> description.append(line).append('\n'));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
    files(image).forEach(file -> description.append("file ").append(file).append('\n'));
    return description.toString();
  }

  /** Reads every sample, sealed and mutable, of every shard. */
  private static void describeSamples(final LocalTimeSeriesType type, final TreeSet<String> lines) throws IOException {
    final TimeSeriesEngine engine = type.getEngine();
    for (int i = 0; i < engine.getShardCount(); i++) {
      final TimeSeriesShard shard = engine.getShard(i);
      final long sealed = shard.getSealedStore().getTotalSampleCount();
      lines.add("shard " + i + " of " + type.getName() + " sealed=" + sealed + " mutable=" + (shard.countSamples() - sealed));
    }

    long samples = 0;
    long checksum = 0;
    for (final Iterator<Object[]> it = engine.iterateQuery(Long.MIN_VALUE, Long.MAX_VALUE, null, null); it.hasNext(); samples++)
      checksum += Arrays.deepHashCode(it.next());
    lines.add("samples of " + type.getName() + " read=" + samples + " checksum=" + checksum);
  }

  /** How many records the index answers with when it is asked for what each of them holds, or what its projection counts. */
  private static String describeAnswers(final Database db, final TypeIndex index) {
    if (index.getType() == Schema.INDEX_TYPE.COLUMNAR) {
      FacetOracle.awaitCaughtUp(db);
      final Map<String, Long> counts = new TreeMap<>();
      FacetOracle.projectionCounts(db, index.getTypeName(), index.getPropertyNames().getFirst(), null, false)
          .forEach((value, count) -> counts.put(value.toString(), count));
      return " facets=" + counts;
    }

    // Before the first search, which builds a graph that is not there
    final StringBuilder answers = new StringBuilder();
    for (final IndexInternal onBucket : index.getIndexesOnBuckets())
      if (onBucket instanceof LSMVectorIndex vectorIndex)
        answers.append(" graph=").append(vectorIndex.getStats().get("persistedGraphNodeCount"));

    long found = 0;
    for (final Iterator<Record> records = db.iterateType(index.getTypeName(), true); records.hasNext(); ) {
      final Document record = records.next().asDocument();
      final Object[] keys = index.getPropertyNames().stream().map(record::get).toArray();
      if (Arrays.stream(keys).noneMatch(key -> key == null) && answersWith(index, keys, record.getIdentity()))
        ++found;
    }
    return answers.append(" found=").append(found).toString();
  }

  private static boolean answersWith(final TypeIndex index, final Object[] keys, final RID rid) {
    switch (index.getType()) {
    case LSM_VECTOR -> {
      for (final IndexInternal onBucket : index.getIndexesOnBuckets())
        for (final Pair<RID, Float> neighbor : ((LSMVectorIndex) onBucket).findNeighborsFromVector((float[]) keys[0], 1))
          if (neighbor.getFirst().equals(rid))
            return true;
      return false;
    }
    case LSM_SPARSE_VECTOR -> {
      for (final IndexInternal onBucket : index.getIndexesOnBuckets())
        for (final RidScore hit : ((LSMSparseVectorIndex) onBucket).topK((int[]) keys[0], (float[]) keys[1], 1_000, null))
          if (hit.rid().equals(rid))
            return true;
      return false;
    }
    default -> {
      for (final Iterator<Identifiable> hits = index.get(keys); hits.hasNext(); )
        if (hits.next().getIdentity().equals(rid))
          return true;
      return false;
    }
    }
  }

  /**
   * The records of {@code typeName}, its subtypes left out, counted by reading them. Not {@code countType}, which answers the counter
   * a bucket keeps: a crash oracle has to see what the pages hold, not what a counter says they hold.
   */
  public static long scanCount(final Database db, final String typeName) {
    final long[] count = new long[1];
    db.transaction(() -> db.scanType(typeName, false, record -> {
      ++count[0];
      return true;
    }));
    return count[0];
  }

  /**
   * The files of the database, without the ones every open and close writes again: the lock, the WAL, the statistics, the last
   * transaction id, the old schema. The projection of a bucket is named by its directory, as a flush or a rebuild of it writes files of
   * other names.
   */
  public static TreeSet<String> files(final Path directory) {
    try (final Stream<Path> files = Files.walk(directory)) {
      final TreeSet<String> names = new TreeSet<>();
      files.filter(Files::isRegularFile).map(directory::relativize)
          .map(file -> (file.startsWith(ColumnarStore.ROOT_DIR) && file.getNameCount() > 2 ? file.subpath(0, 2) : file).toString())
          .filter(name -> !name.endsWith(".wal") && !name.endsWith(".lck") && !name.equals("statistics.json")
              && !name.equals(TransactionManager.LAST_TX_ID_FILE_NAME) && !name.equals(LocalSchema.SCHEMA_PREV_FILE_NAME)).forEach(names::add);
      return names;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Deletes the images this JVM took. */
  public static void deleteAll() {
    FileUtils.deleteRecursively(ROOT.toFile());
  }

  private static Path copy(final Database db, final String point) {
    final Path source = Path.of(db.getDatabasePath());
    try {
      Files.createDirectories(ROOT);
      final Path image = Files.createTempDirectory(ROOT, point + "-");
      final List<Path> files;
      try (final Stream<Path> walk = Files.walk(source)) {
        files = new ArrayList<>(walk.filter(Files::isRegularFile).toList());
      }
      // The WAL first: a page the flush thread writes while the copy runs is then covered by a WAL record older than the page, as it
      // is on a real disk
      files.sort((a, b) -> Boolean.compare(b.toString().endsWith(".wal"), a.toString().endsWith(".wal")));
      for (final Path file : files) {
        final Path target = image.resolve(source.relativize(file).toString());
        Files.createDirectories(target.getParent());
        try {
          Files.copy(file, target);
        } catch (final NoSuchFileException e) {
          // A WAL file whose pages are all on disk was retired meanwhile. Any other file must not vanish under the copy
          if (!file.toString().endsWith(".wal"))
            throw e;
        }
      }
      return image;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
