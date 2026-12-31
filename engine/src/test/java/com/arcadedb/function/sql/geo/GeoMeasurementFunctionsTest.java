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
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

class GeoMeasurementFunctionsTest {

  // ─── geo.buffer ───────────────────────────────────────────────────────────────

  @Nested
  class Buffer {

    @Test
    void sqlHappyPath() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql", "select geo.buffer('POINT (10 20)', 1.0) as wkt");
        assertThat(result.hasNext()).isTrue();
        final String wkt = result.next().getProperty("wkt");
        assertThat(wkt).isNotNull();
        assertThat(wkt).startsWith("POLYGON");
      });
    }

    @Test
    void javaExecuteHappyPath() {
      final Object result = new SQLFunctionGeoBuffer()
          .execute(null, null, null, new Object[] { "POINT (10 20)", 1.0 }, null);
      assertThat(result).isNotNull();
      assertThat((String) result).startsWith("POLYGON");
    }

    @Test
    void nullGeometry_sql_returnsNull() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql", "select geo.buffer(null, 1.0) as wkt");
        assertThat(result.hasNext()).isTrue();
        final String wkt = result.next().getProperty("wkt");
        assertThat(wkt).isNull();
      });
    }

    @Test
    void nullGeometry_execute_returnsNull() {
      assertThat(new SQLFunctionGeoBuffer()
          .execute(null, null, null, new Object[] { null, 1.0 }, null)).isNull();
    }

    @Test
    void nullDistance_execute_returnsNull() {
      assertThat(new SQLFunctionGeoBuffer()
          .execute(null, null, null, new Object[] { "POINT (10 20)", null }, null)).isNull();
    }

    @Test
    void invalidGeometry_execute_throwsException() {
      assertThatThrownBy(() -> new SQLFunctionGeoBuffer()
          .execute(null, null, null, new Object[] { "NOT VALID WKT", 1.0 }, null))
          .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void optionsMap_squareCap() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql",
            "select geo.buffer('POINT (10 20)', 1.0, { endCapStyle: 'SQUARE', quadrantSegments: 4 }) as wkt");
        assertThat(result.hasNext()).isTrue();
        final String wkt = result.next().getProperty("wkt");
        // square cap produces a POLYGON with corners rather than the smooth circle from ROUND.
        assertThat(wkt).startsWith("POLYGON");
      });
    }

    @Test
    void optionsMap_rejectsUnknownKey() {
      assertThatThrownBy(() -> new SQLFunctionGeoBuffer()
          .execute(null, null, null, new Object[] { "POINT (10 20)", 1.0, Map.of("whoops", 1) }, null))
          .hasMessageContaining("whoops")
          .hasMessageContaining("geo.buffer");
    }
  }

  // ─── geo.distance ─────────────────────────────────────────────────────────────

  @Nested
  class Distance {

    @Test
    void sqlHappyPath_meters() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql", "select geo.distance('POINT (0 0)', 'POINT (1 0)') as dist");
        assertThat(result.hasNext()).isTrue();
        final Double dist = result.next().getProperty("dist");
        assertThat(dist).isNotNull();
        assertThat(dist).isGreaterThan(0.0);
      });
    }

    @Test
    void sqlHappyPath_km_lessThanMeters() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet rMeters = db.query("sql", "select geo.distance('POINT (0 0)', 'POINT (1 0)') as dist");
        final Double distM = rMeters.next().getProperty("dist");
        final ResultSet rKm = db.query("sql", "select geo.distance('POINT (0 0)', 'POINT (1 0)', 'km') as dist");
        final Double distKm = rKm.next().getProperty("dist");

        assertThat(distKm).isGreaterThan(0.0);
        assertThat(distKm).isLessThan(distM);
      });
    }

    @Test
    void javaExecuteHappyPath_meters() {
      final Double dist = (Double) new SQLFunctionGeoDistance()
          .execute(null, null, null, new Object[] { "POINT (0 0)", "POINT (1 0)" }, null);
      assertThat(dist).isNotNull();
      assertThat(dist).isGreaterThan(0.0);
    }

    @Test
    void javaExecuteHappyPath_miles() {
      final Double distMi = (Double) new SQLFunctionGeoDistance()
          .execute(null, null, null, new Object[] { "POINT (0 0)", "POINT (1 0)", "mi" }, null);
      assertThat(distMi).isNotNull();
      assertThat(distMi).isGreaterThan(0.0);
    }

    @Test
    void nullFirstArg_sql_returnsNull() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql", "select geo.distance(null, 'POINT (1 0)') as dist");
        assertThat(result.hasNext()).isTrue();
        final Double dist = result.next().getProperty("dist");
        assertThat(dist).isNull();
      });
    }

    @Test
    void nullFirstArg_execute_returnsNull() {
      assertThat(new SQLFunctionGeoDistance()
          .execute(null, null, null, new Object[] { null, "POINT (1 0)" }, null)).isNull();
    }

    @Test
    void nullSecondArg_execute_returnsNull() {
      assertThat(new SQLFunctionGeoDistance()
          .execute(null, null, null, new Object[] { "POINT (0 0)", null }, null)).isNull();
    }

    @Test
    void invalidUnit_execute_throwsIllegalArgument() {
      assertThatThrownBy(() -> new SQLFunctionGeoDistance()
          .execute(null, null, null, new Object[] { "POINT (0 0)", "POINT (1 0)", "lightyear" }, null))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("lightyear");
    }

    @Test
    void allSupportedUnits_execute_returnPositive() {
      for (final String unit : new String[] { "m", "km", "mi", "nmi" }) {
        final Double d = (Double) new SQLFunctionGeoDistance()
            .execute(null, null, null, new Object[] { "POINT (0 0)", "POINT (1 0)", unit }, null);
        assertThat(d).as("unit=%s", unit).isGreaterThan(0.0);
      }
    }
  }

  // ─── geo.area ─────────────────────────────────────────────────────────────────

  @Nested
  class Area {

    @Test
    void sqlHappyPath() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql",
            "select geo.area('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))') as area");
        assertThat(result.hasNext()).isTrue();
        final Double area = result.next().getProperty("area");
        assertThat(area).isNotNull();
        assertThat(area).isGreaterThan(0.0);
      });
    }

    @Test
    void javaExecuteHappyPath() {
      final Double area = (Double) new SQLFunctionGeoArea()
          .execute(null, null, null, new Object[] { "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))" }, null);
      assertThat(area).isNotNull();
      assertThat(area).isGreaterThan(0.0);
    }

    @Test
    void nullInput_sql_returnsNull() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql", "select geo.area(null) as area");
        assertThat(result.hasNext()).isTrue();
        final Double area = result.next().getProperty("area");
        assertThat(area).isNull();
      });
    }

    @Test
    void nullInput_execute_returnsNull() {
      assertThat(new SQLFunctionGeoArea()
          .execute(null, null, null, new Object[] { null }, null)).isNull();
    }

    @Test
    void pointGeometry_execute_returnsZero() {
      // A point has no area
      final Double area = (Double) new SQLFunctionGeoArea()
          .execute(null, null, null, new Object[] { "POINT (5 5)" }, null);
      assertThat(area).isNotNull();
      assertThat(area).isEqualTo(0.0);
    }
  }

  // ─── geo.envelope ─────────────────────────────────────────────────────────────

  @Nested
  class Envelope {

    @Test
    void sqlHappyPath() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql",
            "select geo.envelope('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))') as wkt");
        assertThat(result.hasNext()).isTrue();
        final String wkt = result.next().getProperty("wkt");
        assertThat(wkt).isNotNull();
        assertThat(wkt).startsWith("POLYGON");
        assertThat(wkt).contains("0 0");
        assertThat(wkt).contains("10 10");
      });
    }

    @Test
    void javaExecuteHappyPath() {
      final Object result = new SQLFunctionGeoEnvelope()
          .execute(null, null, null, new Object[] { "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))" }, null);
      assertThat(result).isNotNull();
      assertThat((String) result).startsWith("POLYGON");
    }

    @Test
    void nullInput_sql_returnsNull() throws Exception {
      TestHelper.executeInNewDatabase("GeoMeasurementFunctionsTest", db -> {
        final ResultSet result = db.query("sql", "select geo.envelope(null) as wkt");
        assertThat(result.hasNext()).isTrue();
        final String wkt = result.next().getProperty("wkt");
        assertThat(wkt).isNull();
      });
    }

    @Test
    void nullInput_execute_returnsNull() {
      assertThat(new SQLFunctionGeoEnvelope()
          .execute(null, null, null, new Object[] { null }, null)).isNull();
    }

    @Test
    void invalidWkt_execute_throwsException() {
      assertThatThrownBy(() -> new SQLFunctionGeoEnvelope()
          .execute(null, null, null, new Object[] { "NOT VALID WKT" }, null))
          .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void pointEnvelope_execute_returnsResult() {
      // Envelope of a point is degenerate but should not crash
      final Object result = new SQLFunctionGeoEnvelope()
          .execute(null, null, null, new Object[] { "POINT (5 5)" }, null);
      assertThat(result).isNotNull();
    }
  }

  /**
   * Issue #12972: the haversine formula {@code 2 * atan2(sqrt(h), sqrt(1 - h))} answered NaN for the pairs of points near
   * the antipodes whose {@code h} rounds a few ULPs above 1, in {@code geo.distance}, {@code geo.dWithin} and Cypher
   * {@code point.distance}.
   */
  @Nested
  class AntipodalDistance {
    // a pair that answered NaN before the fix: lon -113.09, lat 2.6 and its antipode
    private static final String POINT_A = "POINT(-113.09 2.6)";
    private static final String POINT_B = "POINT(66.91 -2.6)";
    // half the circumference of the sphere geo.distance measures on: pi * 6371 km
    private static final double HALF_EARTH_METERS = Math.PI * GeoUtils.EARTH_RADIUS_KM * 1000;

    // Regression: #12972
    @Test
    void antipodesOfAWholeGridOfPointsAreHalfTheEarthApart() {
      // counted with primitives and asserted once: an AssertJ assertion per point would allocate a few objects for each of them.
      // The steps are coprime with the 0.01 degree grid the points sit on and about 5% of the grid answered NaN before the fix,
      // so a sweep of ~100k points still reaches thousands of them without costing more than a few milliseconds
      int measured = 0;
      int wrong = 0;
      double firstWrongX = 0;
      double firstWrongY = 0;
      double firstWrongRadians = 0;
      for (int lon = -18_000; lon < 18_000; lon += 97) {
        for (int lat = -9_000; lat <= 9_000; lat += 61) {
          final double x = lon / 100.0;
          final double y = lat / 100.0;
          final double radians = GeoUtils.haversineRadians(x, y, x > 0 ? x - 180 : x + 180, -y);
          // written so that NaN counts as wrong
          if (!(Math.abs(radians - Math.PI) <= 1e-6)) {
            if (wrong == 0) {
              firstWrongX = x;
              firstWrongY = y;
              firstWrongRadians = radians;
            }
            ++wrong;
          }
          ++measured;
        }
      }
      assertThat(measured).as("the sweep still reaches the grid").isGreaterThan(100_000);
      assertThat(wrong).as("antipodes not pi radians apart, the first at %s,%s answered %s", firstWrongX, firstWrongY,
          firstWrongRadians).isZero();
    }

    // Regression: #12972
    @Test
    void theIssuePairIsPiRadiansApart() {
      assertThat(GeoUtils.haversineRadians(-113.09, 2.6, 66.91, -2.6)).isCloseTo(Math.PI, within(1e-9));
      assertThat(GeoUtils.haversineDegrees(-113.09, 2.6, 66.91, -2.6)).isCloseTo(180.0, within(1e-6));
    }

    // Regression: #12972
    @Test
    void aNaNCoordinateStaysNaN() {
      // the clamp must not turn "no distance" into a number: an empty geometry has no distance (issue #12277)
      assertThat(GeoUtils.haversineRadians(Double.NaN, 2.6, 66.91, -2.6)).isNaN();
      assertThat(GeoUtils.haversineRadians(-113.09, 2.6, 66.91, Double.NaN)).isNaN();
    }

    // Regression: #12972
    @Test
    void aLatitudePastThePoleOfARawMapIsNotNaN() {
      // h is a sum of squares, so it is never below 0 for a latitude in [-90, 90], but a raw map reaches point.distance without
      // the check point() makes and 90.5 / 89.5 are the same place seen from both sides of the pole: h rounds to -2e-19 there
      assertThat(GeoUtils.haversineRadians(0, 90.5, 180, 89.5)).isZero();
    }

    // Regression: #12972
    @Test
    void sqlDistanceOfAntipodalPointsIsHalfTheEarth() throws Exception {
      TestHelper.executeInNewDatabase("GeoAntipodalDistanceTest", db -> {
        // geo.dWithin takes its radius in degrees of arc, and the antipodes are 180 of them apart
        try (final ResultSet rs = db.query("sql", "SELECT geo.distance('" + POINT_A + "', '" + POINT_B + "') AS d, "
            + "geo.dWithin('" + POINT_A + "', '" + POINT_B + "', 181) AS near, "
            + "geo.dWithin('" + POINT_A + "', '" + POINT_B + "', 179) AS far")) {
          final Result row = rs.next();
          assertThat(row.<Double>getProperty("d")).isCloseTo(HALF_EARTH_METERS, within(1.0));
          assertThat(row.<Boolean>getProperty("near")).isTrue();
          assertThat(row.<Boolean>getProperty("far")).isFalse();
        }
      });
    }

    // Regression: #12972
    @Test
    void cypherDistanceOfAntipodalPointsIsHalfTheEarth() throws Exception {
      TestHelper.executeInNewDatabase("GeoAntipodalDistanceTest", db -> {
        try (final ResultSet rs = db.query("opencypher",
            "RETURN point.distance(point({longitude: -113.09, latitude: 2.6}), point({longitude: 66.91, latitude: -2.6})) AS d")) {
          final double distance = rs.next().<Number>getProperty("d").doubleValue();
          // point.distance uses the Neo4j earth radius (6378.14 km), not the 6371 km of geo.distance
          assertThat(distance).isCloseTo(Math.PI * 6_378_140.0, within(1.0));
        }
      });
    }

    // Regression: #12972
    @Test
    void cypherDistanceOfRawMapsPastThePoleIsNotNull() throws Exception {
      TestHelper.executeInNewDatabase("GeoAntipodalDistanceTest", db -> {
        // the maps are not built by point(), so their latitude is not checked: both are the same place, seen across the pole
        try (final ResultSet rs = db.query("opencypher",
            "RETURN point.distance({longitude: 0.0, latitude: 90.5}, {longitude: 180.0, latitude: 89.5}) AS d")) {
          final Number distance = rs.next().getProperty("d");
          assertThat(distance).isNotNull();
          assertThat(distance.doubleValue()).isZero();
        }
      });
    }
  }

  /**
   * Regression for #12762: {@code geo.buffer}'s {@code quadrantSegments} was unbounded (a few characters of query text became a
   * polygon of hundreds of millions of vertices) and a value below 1 was silently read as 1.
   */
  @Nested
  class BufferQuadrantSegments extends TestHelper {

    // Regression: #12762
    @Test
    void aValueOutsideTheRangeIsRefusedBeforeAnythingIsBuilt() {
      for (final String value : new String[] { "0", "-1", "10001", "100000000", "2147483647" })
        assertThatThrownBy(() -> buffer(value)).as("quadrantSegments " + value).isInstanceOf(CommandSQLParsingException.class)
            .hasMessageContaining("quadrantSegments");
    }

    // Regression: #12762
    @Test
    void aValueInsideTheRangeStillBuilds() {
      assertThat(buffer("1")).isEqualTo("POLYGON ((1 0, 0 -1, -1 0, 0 1, 1 0))");
      // 4 * 8 + 1 coordinates, the JTS default
      assertThat(buffer("8").split(",")).hasSize(33);
      // the ceiling itself: 4 * 10000 + 1 coordinates
      assertThat(buffer("10000").split(",")).hasSize(40_001);
    }

    private String buffer(final String quadrantSegments) {
      try (final ResultSet rs = database.query("sql",
          "SELECT geo.asText(geo.buffer(geo.point(0, 0), 1, { quadrantSegments: " + quadrantSegments + " })) AS r")) {
        return rs.next().getProperty("r");
      }
    }
  }
}
