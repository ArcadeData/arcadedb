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
package com.arcadedb.index.geospatial;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.function.sql.geo.GeoUtils;
import com.arcadedb.index.TypeIndex;
import org.apache.lucene.spatial.prefix.RecursivePrefixTreeStrategy;
import org.apache.lucene.spatial.prefix.tree.GeohashPrefixTree;
import org.apache.lucene.spatial.query.SpatialArgs;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.locationtech.spatial4j.shape.Shape;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index written before the level of the cells of a shape was bounded (a persisted definition with no {@code boundedDetail}) holds a
 * polar shape cut at the finer level Lucene sizes from the great-circle diagonal of its box. Removing the record, when it is deleted or
 * its geometry updated, has to derive those cells and not only the ones of the bounded level, or the postings written before stay
 * behind for its RID.
 */
class GeoIndexPolarUpgradeTest {
  private static final String POLAR_LINE = "LINESTRING (10 89.5, 20 89.5)";

  @Test
  void deletingARecordWrittenBeforeTheBoundRemovesEveryPostingOfIt(@TempDir final Path directory) throws Exception {
    final String path = directory.resolve("db").toString();
    prepareIndexWrittenBeforeTheBound(path);

    try (final DatabaseFactory factory = new DatabaseFactory(path); final Database database = factory.open()) {
      assertThat(bucketIndex(database).isBoundedDetail()).isFalse();
      assertThat(entries(database)).isGreaterThan(10_000L);
      assertThat(bucketIndex(database).getUpgradeWarning()).as("an index written before the bound asks for a rebuild").contains("#14329");

      database.transaction(() -> database.command("sql", "DELETE FROM Line WHERE g IS NOT NULL").close());

      assertThat(entries(database)).as("postings left for the deleted record").isZero();
    }
  }

  @Test
  void updatingARecordWrittenBeforeTheBoundLeavesOnlyThePostingsOfTheNewShape(@TempDir final Path directory) throws Exception {
    final String path = directory.resolve("db").toString();
    prepareIndexWrittenBeforeTheBound(path);

    try (final DatabaseFactory factory = new DatabaseFactory(path); final Database database = factory.open()) {
      database.transaction(() -> database.command("sql", "UPDATE Line SET g = 'POINT (1 1)'").close());

      assertThat(entries(database)).as("postings of the old shape left beside the one of the point").isEqualTo(1L);
    }
  }

  @Test
  void aRebuildBoundsTheLevelAndAnIndexCreatedNowIsBounded(@TempDir final Path directory) throws Exception {
    final String path = directory.resolve("db").toString();
    prepareIndexWrittenBeforeTheBound(path);

    try (final DatabaseFactory factory = new DatabaseFactory(path); final Database database = factory.open()) {
      database.command("sql", "REBUILD INDEX `Line[g]`").close();
      assertThat(bucketIndex(database).isBoundedDetail()).isTrue();
      assertThat(entries(database)).isLessThan(2_000L);
      assertThat(bucketIndex(database).getUpgradeWarning()).isNull();
      database.transaction(() -> database.command("sql", "DELETE FROM Line WHERE g IS NOT NULL").close());
      assertThat(entries(database)).isZero();
    }

    final String freshPath = directory.resolve("fresh").toString();
    try (final DatabaseFactory factory = new DatabaseFactory(freshPath); final Database database = factory.create()) {
      createType(database);
      assertThat(bucketIndex(database).isBoundedDetail()).isTrue();
    }
    try (final DatabaseFactory factory = new DatabaseFactory(freshPath); final Database database = factory.open()) {
      assertThat(bucketIndex(database).isBoundedDetail()).as("persisted").isTrue();
      assertThat(bucketIndex(database).getUpgradeWarning()).isNull();
    }
  }

  /**
   * Creates the index, strips the field the build before the bound did not write from its definition, and writes a polar record with the
   * cells that build wrote for it (the level taken from the great-circle diagonal only).
   */
  private static void prepareIndexWrittenBeforeTheBound(final String path) throws Exception {
    try (final DatabaseFactory factory = new DatabaseFactory(path); final Database database = factory.create()) {
      createType(database);
    }
    for (final String name : List.of("schema.json", "schema.prev.json")) {
      final Path file = Path.of(path, name);
      if (Files.exists(file))
        Files.writeString(file, Files.readString(file).replaceAll(",?\\s*\"boundedDetail\"\\s*:\\s*(true|false)", ""));
    }

    try (final DatabaseFactory factory = new DatabaseFactory(path); final Database database = factory.open()) {
      final LSMTreeGeoIndex index = bucketIndex(database);
      assertThat(index.isBoundedDetail()).as("a definition without the field is the one before the bound").isFalse();

      final GeohashPrefixTree grid = new GeohashPrefixTree(GeoUtils.getSpatialContext(), index.getPrecision());
      final Shape shape = GeoUtils.parseGeometry(POLAR_LINE);
      final int previousLevel = grid.getLevelForDistance(SpatialArgs.calcDistanceFromErrPct(shape,
          new RecursivePrefixTreeStrategy(grid, "geo").getDistErrPct(), GeoUtils.getSpatialContext()));
      final List<String> cells = new ArrayList<>();
      LSMTreeGeoIndex.forEachPrunedFrontierCell(grid, shape, previousLevel, cells::add);
      assertThat(cells.size()).as("cells of the previous level").isGreaterThan(10_000);

      final RID[] rid = new RID[1];
      database.transaction(() -> {
        rid[0] = database.newDocument("Line").set("g", POLAR_LINE).save().getIdentity();
        // what the build before the bound wrote for it, whatever level this build cuts the shape at
        for (final String cell : cells)
          index.putReplay(new Object[] { cell }, new RID[] { rid[0] });
      });
      assertThat(entries(database)).isGreaterThanOrEqualTo(cells.size());
    }
  }

  private static void createType(final Database database) {
    database.command("sql", "CREATE DOCUMENT TYPE Line");
    database.command("sql", "CREATE PROPERTY Line.g STRING");
    database.command("sql", "CREATE INDEX ON Line (g) GEOSPATIAL");
  }

  private static LSMTreeGeoIndex bucketIndex(final Database database) {
    final TypeIndex typeIndex = database.getSchema().getType("Line").getAllIndexes(false).iterator().next() instanceof final TypeIndex t ? t : null;
    return (LSMTreeGeoIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  private static long entries(final Database database) {
    long total = 0L;
    for (final var index : database.getSchema().getType("Line").getAllIndexes(false))
      total += index.countEntries();
    return total;
  }
}
