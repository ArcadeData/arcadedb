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
package com.arcadedb.function.sql.geo;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * A MULTIPOLYGON with a longitude past 180 is read cut at the antimeridian. When one of its polygons lies beyond the cut and touches it
 * (an island written as 180 .. 190) and another one lies before it, the part cut away at 180 is a polygon and a line, a
 * GEOMETRYCOLLECTION that {@code Geometry.union} refuses, so the whole shape was refused as unreadable ("Cannot parse geometry ... Bad
 * X value 190.0"). A GEOMETRYCOLLECTION is cut member by member, so a polygon in it touching the cut leaves no line at 180 either,
 * and a line touching the cut leaves no point on it.
 */
class GeoAntimeridianTouchingPartsTest extends TestHelper {
  /** A box at 170 .. 175, and one of 10 degrees east of the antimeridian written as 180 .. 190. */
  private static final String TOUCHING = "MULTIPOLYGON (((170 0, 175 0, 175 10, 170 10, 170 0)), ((180 0, 190 0, 190 10, 180 10, 180 0)))";
  /** The same two boxes, the second one written at -180 .. -170. */
  private static final String SPLIT    = "MULTIPOLYGON (((170 0, 175 0, 175 10, 170 10, 170 0)), ((-180 0, -170 0, -170 10, -180 10, -180 0)))";

  @Test
  void polygonsMeetingTheCutAreReadAsTheShapeTheyDescribe() {
    assertThat(value("SELECT geo.within('POINT (172 5)', ?) AS v", TOUCHING)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (-175 5)', ?) AS v", TOUCHING)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (178 5)', ?) AS v", TOUCHING)).isEqualTo(false);
    assertThat(value("SELECT geo.within('POINT (0 5)', ?) AS v", TOUCHING)).isEqualTo(false);
    assertThat(((Number) value("SELECT geo.area(?) AS v", TOUCHING)).doubleValue()).isCloseTo(
        ((Number) value("SELECT geo.area(?) AS v", SPLIT)).doubleValue(), within(1e-9));
    assertThat(value("SELECT geo.equals(?, ?) AS v", TOUCHING, SPLIT)).isEqualTo(true);
  }

  @Test
  void aPolygonTouchingTheCutBesideAnotherOneAcrossIt() {
    final String shape = "MULTIPOLYGON (((167 62, 173 62, 173 68, 167 62)), ((180 65, 182 65, 182 67, 180 65)))";
    assertThat(value("SELECT geo.within('POINT (170 64)', ?) AS v", shape)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (-179.5 65.5)', ?) AS v", shape)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (-178.5 66.9)', ?) AS v", shape)).isEqualTo(false);
  }

  @Test
  void aGeometryCollectionOfPolygonsLeavesNoLineOnTheCut() {
    final String collection = "GEOMETRYCOLLECTION (POLYGON ((170 0, 175 0, 175 10, 170 10, 170 0)), POLYGON ((180 0, 190 0, 190 10, 180 10, 180 0)))";
    assertThat(value("SELECT geo.within('POINT (172 5)', ?) AS v", collection)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (-175 5)', ?) AS v", collection)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (178 5)', ?) AS v", collection)).isEqualTo(false);
    // the line the second polygon leaves at x = 180 is not a member of the shape read
    assertThat(value("SELECT geo.equals(?, ?) AS v", collection, SPLIT)).isEqualTo(true);
  }

  @Test
  void aMixedGeometryCollectionHoldsEachMemberToItsOwnDimension() {
    // a triangle, not a box: geo.equals refuses a collection holding a box written within [-180, 180] (#15440)
    final String touching = "GEOMETRYCOLLECTION (POINT (0 5), LINESTRING (180 20, 190 25), POLYGON ((180 0, 190 0, 190 10, 180 0)))";
    final String split = "GEOMETRYCOLLECTION (POINT (0 5), LINESTRING (-180 20, -170 25), POLYGON ((-180 0, -170 0, -170 10, -180 0)))";
    assertThat(value("SELECT geo.within('POINT (-172 2)', ?) AS v", touching)).isEqualTo(true);
    assertThat(value("SELECT geo.intersects('POINT (0 5)', ?) AS v", touching)).isEqualTo(true);
    assertThat(value("SELECT geo.equals(?, ?) AS v", touching, split)).isEqualTo(true);
  }

  @Test
  void lineStringsTouchingTheCutFromBeyondLeaveNoPointOnIt() {
    assertThat(value("SELECT geo.equals(?, ?) AS v", "LINESTRING (180 0, 190 5)", "LINESTRING (-180 0, -170 5)")).isEqualTo(true);
    assertThat(value("SELECT geo.equals(?, ?) AS v", "MULTILINESTRING ((170 0, 175 5), (180 0, 190 5))",
        "MULTILINESTRING ((170 0, 175 5), (-180 0, -170 5))")).isEqualTo(true);
    assertThat(value("SELECT geo.equals(?, ?) AS v", "MULTIPOINT ((170 0), (190 5))", "MULTIPOINT ((170 0), (-170 5))")).isEqualTo(true);
  }

  @Test
  void aGeoSpatialIndexTakesTheRecord() {
    database.command("sql", "CREATE DOCUMENT TYPE Area");
    database.command("sql", "CREATE PROPERTY Area.g STRING");
    database.command("sql", "CREATE INDEX ON Area (g) GEOSPATIAL");
    database.transaction(() -> database.command("sql", "INSERT INTO Area SET g = ?", TOUCHING));
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM Area WHERE geo.intersects(g, 'POINT (-175 5)') = true")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(1L);
    }
  }

  private Object value(final String sql, final Object... params) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      return rs.next().getProperty("v");
    }
  }
}
