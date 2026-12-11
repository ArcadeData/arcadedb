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

import com.arcadedb.TestHelper;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A GEOSPATIAL index cuts a shape into GeoHash cells, boxes of longitude and latitude, at a level it sizes from the great-circle length
 * of the diagonal of the shape's bounding box. Near a pole that length is a small part of the extent of the shape in longitude, so a
 * line along a parallel was cut into cells thousands of times narrower than it is long: the same ten degrees of line cost 458 entries on
 * the equator and tens of thousands at 89.5 degrees, and a line along the parallel of 90 degrees (or a thin band round the pole) never
 * finished and filled the heap.
 */
class LSMTreeGeoIndexPolarShapeTest extends TestHelper {
  private static final String EQUATOR_LINE = "LINESTRING (10 0, 20 0)";
  private static final String POLAR_LINE   = "LINESTRING (10 89.5, 20 89.5)";

  @Test
  void aLineAlongAPolarParallelCostsAsManyCellsAsOneAlongTheEquator() {
    database.command("sql", "CREATE DOCUMENT TYPE Equator");
    database.command("sql", "CREATE PROPERTY Equator.g STRING");
    database.command("sql", "CREATE INDEX ON Equator (g) GEOSPATIAL");
    database.command("sql", "CREATE DOCUMENT TYPE Polar");
    database.command("sql", "CREATE PROPERTY Polar.g STRING");
    database.command("sql", "CREATE INDEX ON Polar (g) GEOSPATIAL");

    database.transaction(() -> {
      database.command("sql", "INSERT INTO Equator SET g = ?", EQUATOR_LINE);
      database.command("sql", "INSERT INTO Polar SET g = ?", POLAR_LINE);
    });

    final long equator = entries("Equator");
    final long polar = entries("Polar");
    assertThat(equator).isPositive();
    // the same extent in degrees, so the same order of cells. The level of a line on the equator and of one at 30 or 60 degrees already
    // differs by one (458 against 229 entries), so a factor of 4 leaves room for one level either way and still fails the 63 times as
    // many (29,128) the polar line cost before
    assertThat(polar).isLessThan(equator * 4);
  }

  /**
   * The floor only ever raises the tolerated error where a degree of longitude is less than half a degree of arc, so up to about the
   * parallel of 60 degrees a shape is cut at the level it always was and the data already indexed there keeps its layout. The counts are
   * the ones the index wrote before the floor existed.
   */
  @Test
  void aShapeAwayFromThePolesIsCutIntoTheCellsItAlwaysWas() {
    final String[] shapes = { EQUATOR_LINE, "LINESTRING (10 30, 20 30)", "LINESTRING (10 45, 20 45)", "LINESTRING (10 60, 20 60)",
        "LINESTRING (10 -45, 20 -45)", "LINESTRING (12 41, 13 42)", "LINESTRING (0 -60, 0 60)", "LINESTRING (-170 20, 170 20)",
        "POLYGON ((0 40, 10 40, 10 50, 0 50, 0 40))", "POLYGON ((-180 -60, 180 -60, 180 60, -180 60, -180 -60))",
        "POLYGON ((-180 -90, 180 -90, 180 90, -180 90, -180 -90))" };
    final long[] expected = { 458, 229, 458, 229, 458, 274, 172, 242, 2302, 1680, 32 };
    for (int i = 0; i < shapes.length; i++) {
      final String type = "Mid" + i;
      database.command("sql", "CREATE DOCUMENT TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".g STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (g) GEOSPATIAL");
      final String shape = shapes[i];
      database.transaction(() -> database.command("sql", "INSERT INTO " + type + " SET g = ?", shape));
      assertThat(entries(type)).as("entries of %s", shape).isEqualTo(expected[i]);
    }
  }

  @Test
  void theIndexAnswersAsAScanDoesForShapesAlongAPolarParallel() {
    database.command("sql", "CREATE DOCUMENT TYPE Shape");
    database.command("sql", "CREATE PROPERTY Shape.id INTEGER");
    database.command("sql", "CREATE PROPERTY Shape.g STRING");
    database.command("sql", "CREATE INDEX ON Shape (g) GEOSPATIAL");
    final String[] shapes = { POLAR_LINE, "LINESTRING (-170 -89.5, 170 -89.5)", "POLYGON ((-180 89, 180 89, 180 89.01, -180 89.01, -180 89))",
        "POLYGON ((0 80, 10 80, 10 90, 0 90, 0 80))", "POINT (15 89.5)", "POINT (15 89.6)", "POINT (0 90)", "POINT (170 -89.5)" };
    database.transaction(() -> {
      for (int i = 0; i < shapes.length; i++)
        database.command("sql", "INSERT INTO Shape SET id = ?, g = ?", i, shapes[i]);
    });

    for (final String probe : new String[] { "POINT (15 89.5)", "LINESTRING (12 89.5, 14 89.5)", "LINESTRING (0 89.2, 180 89.2)",
        "POLYGON ((5 85, 25 85, 25 90, 5 90, 5 85))", "POLYGON ((-10 -90, 10 -90, 10 -80, -10 -80, -10 -90))", "LINESTRING (-100 89.01, 100 89.01)" }) {
      final Set<Integer> indexed = new TreeSet<>();
      try (final ResultSet rs = database.query("sql", "SELECT id FROM Shape WHERE geo.intersects(g, ?) = true", probe)) {
        while (rs.hasNext())
          indexed.add(rs.next().<Number>getProperty("id").intValue());
      }
      final Set<Integer> scanned = new TreeSet<>();
      try (final ResultSet rs = database.query("sql", "SELECT id, geo.intersects(g, ?) AS hit FROM Shape", probe)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          if (Boolean.TRUE.equals(row.getProperty("hit")))
            scanned.add(row.<Number>getProperty("id").intValue());
        }
      }
      assertThat(indexed).as("intersects %s", probe).isEqualTo(scanned);
    }
  }

  private long entries(final String type) {
    long total = 0L;
    for (final TypeIndex index : database.getSchema().getType(type).getAllIndexes(false))
      total += index.countEntries();
    return total;
  }
}
