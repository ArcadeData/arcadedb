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
import com.arcadedb.engine.Bucket;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * Copies of a database directory taken while a statement runs, each one what a process killed at that moment would leave behind
 * (issue #14339). Nothing is flushed or closed for a copy, and each one is opened as the crashed database it is.
 */
public final class CrashImages {
  private static final Path ROOT = Path.of("target", "crash-images");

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

  /** Opens the image and tells what is in it: the schema, the records, and the files left on disk after the open. */
  public static String describe(final Path image) {
    final StringBuilder description = new StringBuilder();
    try (final DatabaseFactory factory = new DatabaseFactory(image.toString()); final Database db = factory.open()) {
      final LocalSchema schema = (LocalSchema) db.getSchema().getEmbedded();

      final TreeSet<String> lines = new TreeSet<>();
      for (final DocumentType type : schema.getTypes()) {
        lines.add("type " + type.getName() + " " + type.getClass().getSimpleName() + " supers="
            + new TreeSet<>(type.getSuperTypes().stream().map(DocumentType::getName).toList()) + " buckets="
            + new TreeSet<>(type.getBuckets(false).stream().map(b -> b.getName()).toList()) + " records="
            + (type instanceof LocalTimeSeriesType ? "-" : db.countType(type.getName(), false)));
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
      }
      for (final Index index : schema.getIndexes())
        lines.add("index " + index.getName() + " on " + index.getTypeName() + index.getPropertyNames() + " unique=" + index.isUnique()
            + " valid=" + ((IndexInternal) index).isValid() + " entries=" + index.countEntries()
            + (index instanceof TypeIndex typeIndex ? " buckets=" + typeIndex.countIndexesOnBuckets() : ""));
      for (final Bucket bucket : schema.getBuckets())
        lines.add("bucket " + bucket.getName());
      for (final MaterializedView view : schema.getMaterializedViews())
        lines.add("view " + view.getName());
      lines.forEach(line -> description.append(line).append('\n'));
    }
    files(image).forEach(file -> description.append("file ").append(file).append('\n'));
    return description.toString();
  }

  /** The files of the database, without the ones every open and close writes again: the lock, the WAL, the statistics, the old schema. */
  public static TreeSet<String> files(final Path directory) {
    try (final Stream<Path> files = Files.walk(directory)) {
      final TreeSet<String> names = new TreeSet<>();
      files.filter(Files::isRegularFile).map(file -> directory.relativize(file).toString())
          .filter(name -> !name.endsWith(".wal") && !name.endsWith(".lck") && !name.equals("statistics.json")
              && !name.equals(LocalSchema.SCHEMA_PREV_FILE_NAME)).forEach(names::add);
      return names;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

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
