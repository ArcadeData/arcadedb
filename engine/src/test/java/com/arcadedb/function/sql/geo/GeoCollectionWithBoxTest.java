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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.spatial4j.shape.Rectangle;
import org.locationtech.spatial4j.shape.ShapeCollection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Spatial4j reads an axis-aligned box as a {@link Rectangle}, so a GEOMETRYCOLLECTION holding one is a
 * {@link ShapeCollection} with a rectangle in it. The JTS-backed functions ({@code geo.equals}, {@code geo.crosses},
 * {@code geo.overlaps}, {@code geo.touches}, {@code geo.buffer}, {@code geo.asGeoJson}) refused it with "Unknown geometry
 * type: ENVELOPE", because the collection went back through its Spatial4j WKT, where the rectangle is an {@code ENVELOPE}
 * the JTS reader cannot read (issue #15440). {@code geo.distance} and {@code geo.dWithin} refused it too, because Spatial4j
 * has no JTS geometry for a collection.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GeoCollectionWithBoxTest extends TestHelper {
  private static final String BOX        = "POLYGON ((10 0, 20 0, 20 10, 10 10, 10 0))";
  private static final String COLLECTION = "GEOMETRYCOLLECTION (POINT (0 5), " + BOX + ")";
  /** A box across the antimeridian, as a member of a collection. */
  private static final String CROSSING   = "GEOMETRYCOLLECTION (POINT (0 5), ENVELOPE (170, -170, 10, 0))";
  private static final String NESTED     = "GEOMETRYCOLLECTION (POINT (0 5), GEOMETRYCOLLECTION (POINT (1 1), " + BOX + "))";

  @Test
  void theCollectionIsReadAsACollectionHoldingARectangle() {
    // the shape the issue is about: if Spatial4j ever reads the box as a polygon, this test no longer covers the defect
    final ShapeCollection<?> shape = (ShapeCollection<?>) GeoUtils.parseGeometry(COLLECTION);
    assertThat(shape.get(1)).isInstanceOf(Rectangle.class);

    final Geometry jts = GeoUtils.parseJtsGeometry(shape);
    assertThat(jts).isInstanceOf(GeometryCollection.class);
    assertThat(jts.norm()).isEqualTo(GeoUtils.parseJtsGeometry(COLLECTION).norm());
  }

  @Test
  void geoEqualsAnswersForACollectionHoldingABox() {
    assertThat(value("SELECT geo.equals(?, ?) AS v", COLLECTION, COLLECTION)).isEqualTo(true);
    // the same box with its ring walked the other way
    assertThat(value("SELECT geo.equals(?, ?) AS v", COLLECTION,
        "GEOMETRYCOLLECTION (POINT (0 5), POLYGON ((10 0, 10 10, 20 10, 20 0, 10 0)))")).isEqualTo(true);
    assertThat(value("SELECT geo.equals(?, ?) AS v", COLLECTION,
        "GEOMETRYCOLLECTION (POINT (0 6), " + BOX + ")")).isEqualTo(false);
    assertThat(value("SELECT geo.equals(?, ?) AS v", COLLECTION,
        "GEOMETRYCOLLECTION (POINT (0 5), POLYGON ((10 0, 21 0, 21 10, 10 10, 10 0)))")).isEqualTo(false);
    // the collection as a parsed shape, not as text
    assertThat(value("SELECT geo.equals(geo.geomFromText(?), ?) AS v", COLLECTION, COLLECTION)).isEqualTo(true);
  }

  @Test
  void theOtherJtsPredicatesTreatABoxLikeAnyOtherPolygonOfTheCollection() {
    // the collection holding a box reaches JTS and answers as the one holding a triangle that covers the same part of the
    // line, instead of failing on the ENVELOPE text before it
    final String triangle = "GEOMETRYCOLLECTION (POINT (0 5), POLYGON ((10 0, 20 0, 15 10, 10 0)))";
    // (JTS's crosses takes no GEOMETRYCOLLECTION at all, whatever it holds: both fail the same way there)
    for (final String function : new String[] { "crosses", "overlaps", "touches" })
      for (final String other : new String[] { "LINESTRING (15 -5, 15 5)", "POLYGON ((15 -5, 25 -5, 25 5, 15 5, 15 -5))",
          "POLYGON ((20 -5, 30 -5, 30 0, 20 0, 20 -5))" }) {
        final String sql = "SELECT geo." + function + "(?, ?) AS v";
        assertThat(outcome(sql, other, COLLECTION)).as("%s(%s)", function, other).doesNotContain("ENVELOPE")
            .isEqualTo(outcome(sql, other, triangle));
      }
  }

  @Test
  void geoAsGeoJsonAndGeoBufferAcceptACollectionHoldingABox() {
    final JSONObject json = new JSONObject((String) value("SELECT geo.asGeoJson(geo.geomFromText(?)) AS v", COLLECTION));
    assertThat(json.getString("type")).isEqualTo("GeometryCollection");
    final JSONArray geometries = json.getJSONArray("geometries");
    assertThat(geometries.length()).isEqualTo(2);
    assertThat(geometries.getJSONObject(0).getString("type")).isEqualTo("Point");
    assertThat(geometries.getJSONObject(1).getString("type")).isEqualTo("Polygon");

    final String buffer = (String) value("SELECT geo.buffer(geo.geomFromText(?), 1) AS v", COLLECTION);
    assertThat(value("SELECT geo.within('POINT (15 5)', ?) AS v", buffer)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (0.5 5)', ?) AS v", buffer)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (5 5)', ?) AS v", buffer)).isEqualTo(false);
  }

  @Test
  void anEnvelopeMemberWrittenAsTextIsReadToo() {
    // Spatial4j's ENVELOPE text inside a collection, which only Spatial4j reads, given as text to a function that reads it
    // with JTS
    final JSONObject json = new JSONObject(
        (String) value("SELECT geo.asGeoJson('GEOMETRYCOLLECTION (POINT (0 5), ENVELOPE (10, 20, 10, 0))') AS v"));
    assertThat(json.getJSONArray("geometries").getJSONObject(1).getString("type")).isEqualTo("Polygon");
    assertThat(value("SELECT geo.equals('GEOMETRYCOLLECTION (POINT (0 5), ENVELOPE (10, 20, 10, 0))', ?) AS v",
        COLLECTION)).isEqualTo(true);
  }

  @Test
  void aBoxAcrossTheAntimeridianInACollectionIsSplitThere() {
    final JSONObject json = new JSONObject((String) value("SELECT geo.asGeoJson(geo.geomFromText(?)) AS v", CROSSING));
    final JSONObject box = json.getJSONArray("geometries").getJSONObject(1);
    assertThat(box.getString("type")).isEqualTo("MultiPolygon");
    assertThat(box.getJSONArray("coordinates").getJSONArray(0).getJSONArray(0).toString()).isEqualTo(
        "[[170.0,0.0],[180.0,0.0],[180.0,10.0],[170.0,10.0],[170.0,0.0]]");
    assertThat(box.getJSONArray("coordinates").getJSONArray(1).getJSONArray(0).toString()).isEqualTo(
        "[[-180.0,0.0],[-170.0,0.0],[-170.0,10.0],[-180.0,10.0],[-180.0,0.0]]");

    assertThat(value("SELECT geo.equals(?, ?) AS v", CROSSING,
        "GEOMETRYCOLLECTION (POINT (0 5), MULTIPOLYGON (((170 0, 180 0, 180 10, 170 10, 170 0)), "
            + "((-180 0, -170 0, -170 10, -180 10, -180 0))))")).isEqualTo(true);
    // the box is the 20 degrees across the antimeridian, not the 340-degree band between its meridians
    assertThat(value("SELECT geo.equals(?, ?) AS v", CROSSING,
        "GEOMETRYCOLLECTION (POINT (0 5), POLYGON ((-170 0, 170 0, 170 10, -170 10, -170 0)))")).isEqualTo(false);
    final String buffer = (String) value("SELECT geo.buffer(geo.geomFromText(?), 1) AS v", CROSSING);
    assertThat(value("SELECT geo.within('POINT (175 5)', ?) AS v", buffer)).isEqualTo(true);
    assertThat(value("SELECT geo.within('POINT (100 5)', ?) AS v", buffer)).isEqualTo(false);
  }

  @Test
  void aNestedCollectionHoldingABoxIsConvertedMemberByMember() {
    assertThat(value("SELECT geo.equals(?, ?) AS v", NESTED, NESTED)).isEqualTo(true);
    assertThat(value("SELECT geo.equals(?, ?) AS v", NESTED, COLLECTION)).isEqualTo(false);

    final JSONObject json = new JSONObject((String) value("SELECT geo.asGeoJson(geo.geomFromText(?)) AS v", NESTED));
    final JSONObject inner = json.getJSONArray("geometries").getJSONObject(1);
    assertThat(inner.getString("type")).isEqualTo("GeometryCollection");
    assertThat(inner.getJSONArray("geometries").getJSONObject(1).getString("type")).isEqualTo("Polygon");
  }

  @Test
  void theDistanceToACollectionHoldingABoxIsTheDistanceToItsNearestMember() {
    // the box is the nearest member to (50 50): its corner (20 10)
    final double toCollection = ((Number) value("SELECT geo.distance(?, 'POINT (50 50)') AS v", COLLECTION)).doubleValue();
    final double toBox = ((Number) value("SELECT geo.distance(?, 'POINT (50 50)') AS v", BOX)).doubleValue();
    assertThat(toCollection).isCloseTo(toBox, within(1e-6));
    assertThat(toCollection).isCloseTo(((Number) value("SELECT geo.distance('POINT (20 10)', 'POINT (50 50)') AS v")).doubleValue(),
        within(1e-6));

    assertThat(value("SELECT geo.dWithin(?, 'POINT (25 5)', 6) AS v", COLLECTION)).isEqualTo(true);
    assertThat(value("SELECT geo.dWithin(?, 'POINT (25 5)', 4) AS v", COLLECTION)).isEqualTo(false);
    assertThat(((Number) value("SELECT geo.distance(?, 'POINT (50 50)') AS v", NESTED)).doubleValue()).isCloseTo(toBox,
        within(1e-6));
  }

  @Test
  void aPointIsComparedWithAllItsDecimals() {
    // a point went through the Spatial4j WKT writer, which keeps 6 decimals: two points 3e-7 degrees apart were equal
    assertThat(value("SELECT geo.equals('POINT (1.1234561 2)', 'POINT (1.1234564 2)') AS v")).isEqualTo(false);
    assertThat(value("SELECT geo.equals('POINT (1.1234561 2)', 'POINT (1.1234561 2)') AS v")).isEqualTo(true);
    assertThat(GeoUtils.parseJtsGeometry(GeoUtils.parseGeometry("POINT (1.123456789012345 2.123456789012345)")).getCoordinate().x)
        .isEqualTo(1.123456789012345);
    assertThat(GeoUtils.parseJtsGeometry(GeoUtils.parseGeometry("POINT EMPTY")).isEmpty()).isTrue();
  }

  /** The value of the query, or the message of the exception it fails with. */
  private String outcome(final String sql, final Object... args) {
    try {
      return String.valueOf(value(sql, args));
    } catch (final IllegalArgumentException e) {
      return e.getMessage();
    }
  }

  private Object value(final String sql, final Object... args) {
    try (final ResultSet result = database.query("sql", sql, args)) {
      return result.next().getProperty("v");
    }
  }
}
