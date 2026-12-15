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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * point(): SRID, CRS names and coordinates read from properties, construction from x/y/z or longitude/latitude/height maps,
 * 3D distance and bounding boxes, and the order of points among themselves and among the other kinds of values (ORDER BY,
 * min(), max()).
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name or its Javadoc carries.
 */
class CypherPointTest {
  /**
   * Regression test for issue #3993: Cypher {@code point()} must expose the SRID Neo4j reports for every
   * coordinate reference system (7203/9157 cartesian, 4326/4979 WGS-84).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue3993PointSrid extends TestHelper {

    private Map<?, ?> point(final String expression) {
      try (final ResultSet rs = database.command("opencypher", "RETURN " + expression + " AS p")) {
        return (Map<?, ?>) rs.next().getProperty("p");
      }
    }

    @Test
    void cartesian2DDefaultsToSrid7203() {
      final Map<?, ?> p = point("point({x: 2.3, y: 4.5})");
      assertThat(p.get("srid")).isEqualTo(7203);
      assertThat(p.get("crs")).isEqualTo("cartesian");
    }

    @Test
    void cartesian3DDefaultsToSrid9157() {
      final Map<?, ?> p = point("point({x: 2.3, y: 4.5, z: 1.0})");
      assertThat(p.get("srid")).isEqualTo(9157);
      assertThat(p.get("crs")).isEqualTo("cartesian-3d");
    }

    @Test
    void wgs84SridsAreUnchanged() {
      assertThat(point("point({longitude: 1, latitude: 2})").get("srid")).isEqualTo(4326);
      assertThat(point("point({longitude: 1, latitude: 2, height: 3})").get("srid")).isEqualTo(4979);
    }

    @Test
    void sridDerivedFromExplicitCrs() {
      assertThat(point("point({x: 1, y: 2, crs: 'WGS-84'})").get("srid")).isEqualTo(4326);
      assertThat(point("point({x: 1, y: 2, z: 3, crs: 'WGS-84-3D'})").get("srid")).isEqualTo(4979);
      assertThat(point("point({x: 1, y: 2, crs: 'cartesian'})").get("srid")).isEqualTo(7203);
      assertThat(point("point({x: 1, y: 2, z: 3, crs: 'cartesian-3D'})").get("srid")).isEqualTo(9157);
    }

    @Test
    void crsDerivedFromExplicitSrid() {
      final Map<?, ?> p = point("point({x: 1, y: 2, srid: 4326})");
      assertThat(p.get("srid")).isEqualTo(4326);
      assertThat(p.get("crs")).isEqualTo("wgs-84");
      assertThat(point("point({x: 1, y: 2, srid: 7203})").get("crs")).isEqualTo("cartesian");
    }

    @Test
    void sridDerivedFromLowerCaseCrs() {
      assertThat(point("point({x: 1, y: 2, crs: 'wgs-84'})").get("srid")).isEqualTo(4326);
      assertThat(point("point({x: 1, y: 2, z: 3, crs: 'wgs-84-3d'})").get("srid")).isEqualTo(4979);
      assertThat(point("point({x: 1, y: 2, z: 3, crs: 'cartesian-3d'})").get("srid")).isEqualTo(9157);
    }

    @Test
    void mismatchedCrsAndSridIsRejected() {
      assertThatThrownBy(() -> point("point({x: 1, y: 2, crs: 'WGS-84', srid: 7203})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
      assertThat(point("point({x: 1, y: 2, crs: 'WGS-84', srid: 4326})").get("srid")).isEqualTo(4326);
    }

    @Test
    void unknownSridFallsBackToCartesianName() {
      final Map<?, ?> p = point("point({x: 1, y: 2, srid: 9999})");
      assertThat(p.get("srid")).isEqualTo(9999);
      assertThat(p.get("crs")).isEqualTo("cartesian");
    }

    @Test
    void unknownCrsNameIsKeptWithoutSrid() {
      final Map<?, ?> p = point("point({x: 1, y: 2, crs: 'foo'})");
      assertThat(p.get("crs")).isEqualTo("foo");
      assertThat(p.containsKey("srid")).isFalse();
    }

    @Test
    void dimensionMismatchIsRejected() {
      assertThatThrownBy(() -> point("point({x: 1, y: 2, z: 3, crs: 'WGS-84'})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
      assertThatThrownBy(() -> point("point({x: 1, y: 2, z: 3, srid: 4326})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
      assertThatThrownBy(() -> point("point({x: 1, y: 2, crs: 'cartesian-3D'})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
    }

    @Test
    void positionalFormHasWgs84Srid() {
      assertThat(point("point(1, 2)").get("srid")).isEqualTo(4326);
    }

    @Test
    void xyPointWithGeographicSridIsGeographicForDistance() {
      try (final ResultSet rs = database.command("opencypher",
          "RETURN point.distance(point({x: 1, y: 2, srid: 4326}), point({longitude: 1, latitude: 2})) AS d")) {
        assertThat(((Number) rs.next().getProperty("d")).doubleValue()).isEqualTo(0.0);
      }
    }

    @Test
    void anyCaseCrsIsStoredCanonicallyAndIsGeographic() {
      assertThat(point("point({x: 1, y: 2, crs: 'WGS-84'})").get("crs")).isEqualTo("wgs-84");
      try (final ResultSet rs = database.command("opencypher",
          "RETURN point.distance(point({x: 1, y: 2, crs: 'wgs-84'}), point({x: 1, y: 3, crs: 'WGS-84'})) AS d")) {
        // one degree of latitude is about 111 km, only possible when both points are measured geographically
        assertThat(((Number) rs.next().getProperty("d")).doubleValue()).isBetween(110_000.0, 112_000.0);
      }
    }

    @Test
    void fractionalOrNegativeSridIsRejected() {
      assertThatThrownBy(() -> point("point({x: 1, y: 2, srid: 4326.9})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
      assertThatThrownBy(() -> point("point({x: 1, y: 2, srid: -1})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
    }

    @Test
    void knownSridWithUnknownCrsIsRejected() {
      assertThatThrownBy(() -> point("point({x: 1, y: 2, crs: 'foo', srid: 4326})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
    }

    @Test
    void nonStringCrsIsRejected() {
      assertThatThrownBy(() -> point("point({x: 1, y: 2, crs: 123})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
    }

    @Test
    void unknownCrsOrSridWith3DCoordinates() {
      final Map<?, ?> unknownCrs = point("point({x: 1, y: 2, z: 3, crs: 'foo'})");
      assertThat(unknownCrs.get("crs")).isEqualTo("foo");
      assertThat(unknownCrs.containsKey("srid")).isFalse();
      assertThat(point("point({x: 1, y: 2, z: 3, srid: 9999})").get("crs")).isEqualTo("cartesian-3d");
    }

    @Test
    void sridBoundaryValues() {
      assertThat(point("point({x: 1, y: 2, srid: 4326.0})").get("srid")).isEqualTo(4326);
      assertThatThrownBy(() -> point("point({x: 1, y: 2, srid: 0.0 / 0.0})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
      assertThatThrownBy(() -> point("point({x: 1, y: 2, srid: 4294971622})")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("point()");
    }

    @Test
    void threeDimensionalSridsAndBounds() {
      assertThat(point("point({x: 1, y: 2, z: 3, srid: 4979})").get("crs")).isEqualTo("wgs-84-3d");
      assertThat(point("point({x: 1, y: 2, z: 3, srid: 9157})").get("crs")).isEqualTo("cartesian-3d");
      assertThatThrownBy(() -> point("point({x: 1, y: 2, z: 3, srid: 7203})")).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("dimension");
      assertThat(point("point({x: 1, y: 2, srid: 2147483647})").get("srid")).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void unknownCrsAndUnknownSridAreKept() {
      final Map<?, ?> p = point("point({x: 1, y: 2, crs: 'foo', srid: 9999})");
      assertThat(p.get("crs")).isEqualTo("foo");
      assertThat(p.get("srid")).isEqualTo(9999);
    }

    // A null z is a null value of the map: the point is null, as in Neo4j (issue #14064)
    @Test
    void nullZIsANullPoint() {
      assertThat(point("point({x: 1, y: 2, z: null, srid: 4326})")).isNull();
    }

    @Test
    void threeDimensionalSridOrCrsWithoutZIsRejected() {
      assertThatThrownBy(() -> point("point({x: 1, y: 2, srid: 9157})")).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("dimension");
      assertThatThrownBy(() -> point("point({x: 1, y: 2, crs: 'WGS-84-3D'})")).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("dimension");
    }

    @Test
    void mixedCaseCrsWithMatchingSridIsCanonicalized() {
      final Map<?, ?> p = point("point({x: 1, y: 2, crs: 'Wgs-84', srid: 4326})");
      assertThat(p.get("crs")).isEqualTo("wgs-84");
      assertThat(p.get("srid")).isEqualTo(4326);
    }

    // A null crs or srid is a null value of the map: the point is null, as in Neo4j (issue #14064)
    @Test
    void nullCrsOrNullSridIsANullPoint() {
      assertThat(point("point({x: 1, y: 2, crs: null})")).isNull();
      assertThat(point("point({x: 1, y: 2, srid: null})")).isNull();
    }
  }

  /**
   * Reproducer for <a href="https://github.com/ArcadeData/arcadedb/issues/4305">issue #4305</a>:
   * point() over a latitude property surfaced as String triggered an internal ClassCastException.
   * <p>
   * The user's scenario is a database where the {@code City.lat} property is declared as
   * {@link Type#STRING} (or otherwise gets stored as a String). When they call
   * {@code point({latitude: c.lat, longitude: c.lon})}, the function fails with a raw
   * {@link ClassCastException} from {@code java.lang.String cannot be cast to java.lang.Number}.
   * The fix coerces numeric strings to {@link Number} and otherwise raises a clean
   * {@link CommandSemanticException} naming the offending key.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue4305 extends TestHelper {
    @Test
    void propertyNamedLatStaysNumeric() {
      database.command("opencypher", "CREATE (:City {lat: 1.0, lon: 2.0})");

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (c:City) RETURN c.lat AS lat, c.lon AS lon")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("lat")).isInstanceOf(Number.class);
        assertThat(row.<Object>getProperty("lon")).isInstanceOf(Number.class);
      }
    }

    @Test
    void pointFromLatLonProperties() {
      database.command("opencypher", "CREATE (:City {lat: 1.0, lon: 2.0})");

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (c:City) RETURN point({latitude: c.lat, longitude: c.lon}) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        final Object point = rs.next().getProperty("p");
        assertThat(point).isInstanceOf(Map.class);
        final Map<?, ?> p = (Map<?, ?>) point;
        assertThat(((Number) p.get("latitude")).doubleValue()).isEqualTo(1.0);
        assertThat(((Number) p.get("longitude")).doubleValue()).isEqualTo(2.0);
      }
    }

    /**
     * The actual reproducer for the reported ClassCastException: declare the schema with
     * {@code lat} as a STRING so writes are coerced to {@link String}. point() must coerce
     * a numeric string back to a number rather than crashing.
     */
    @Test
    void pointCoercesNumericStringFromSchemaTypedStringProperty() {
      final VertexType city = database.getSchema().createVertexType("City");
      city.createProperty("lat", Type.STRING);
      city.createProperty("lon", Type.DOUBLE);
      database.command("opencypher", "CREATE (:City {lat: 1.0, lon: 2.0})");

      try (final ResultSet check = database.query("opencypher",
          "MATCH (c:City) RETURN c.lat AS lat, c.lon AS lon")) {
        assertThat(check.hasNext()).isTrue();
        final Result row = check.next();
        // lat is stored as String because the schema declares it so - reproduce the user's state
        assertThat(row.<Object>getProperty("lat")).isInstanceOf(String.class);
        assertThat(row.<Object>getProperty("lon")).isInstanceOf(Number.class);
      }

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (c:City) RETURN point({latitude: c.lat, longitude: c.lon}) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        final Object point = rs.next().getProperty("p");
        assertThat(point).as("point() must not crash on a numeric string and must return a usable point")
            .isInstanceOf(Map.class);
        final Map<?, ?> p = (Map<?, ?>) point;
        assertThat(((Number) p.get("latitude")).doubleValue()).isEqualTo(1.0);
        assertThat(((Number) p.get("longitude")).doubleValue()).isEqualTo(2.0);
      }
    }

    /**
     * When the value cannot be coerced (non-numeric string), point() must raise a clean,
     * user-facing error naming the bad key - never a raw ClassCastException.
     */
    @Test
    void pointRaisesCleanErrorOnNonNumericString() {
      final VertexType city = database.getSchema().createVertexType("Place");
      city.createProperty("lat", Type.STRING);
      city.createProperty("lon", Type.STRING);
      database.command("opencypher", "CREATE (:Place {lat: 'abc', lon: 'def'})");

      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("opencypher",
            "MATCH (p:Place) RETURN point({latitude: p.lat, longitude: p.lon}) AS pt")) {
          rs.stream().toList();
        }
      })
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("point()")
          .hasMessageMatching("(?s).*(latitude|longitude).*")
          .hasMessageMatching("(?s).*(abc|def).*");
    }

    @Test
    void pointFromXvYvPropertiesControl() {
      // From the issue: using property names other than lat/lon works fine.
      database.command("opencypher", "CREATE (:Town {xv: 1.0, yv: 2.0})");

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (c:Town) RETURN point({latitude: c.xv, longitude: c.yv}) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        final Object point = rs.next().getProperty("p");
        assertThat(point).isInstanceOf(Map.class);
        final Map<?, ?> p = (Map<?, ?>) point;
        assertThat(((Number) p.get("latitude")).doubleValue()).isEqualTo(1.0);
        assertThat(((Number) p.get("longitude")).doubleValue()).isEqualTo(2.0);
      }
    }
  }

  /**
   * Regression tests for #11113: the crs name of a point was {@code WGS-84}, {@code WGS-84-3D} and {@code cartesian-3D}, where
   * Neo4j (and its Cypher manual) answers {@code wgs-84}, {@code wgs-84-3d} and {@code cartesian-3d}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue11113PointCrsNameCase extends TestHelper {

    @Test
    void everyConstructorAnswersNeo4jSpelling() {
      assertThat(crs("point({longitude: 1, latitude: 2, height: 3})")).isEqualTo("wgs-84-3d");
      assertThat(crs("point({longitude: 1.5, latitude: 2.5})")).isEqualTo("wgs-84");
      assertThat(crs("point({x: 1, y: 2, z: 3})")).isEqualTo("cartesian-3d");
      assertThat(crs("point({x: 1, y: 2})")).isEqualTo("cartesian");
      // ArcadeDB's positional form is WGS-84 too
      assertThat(crs("point(1, 2)")).isEqualTo("wgs-84");
    }

    @Test
    void aNameOrSridGivenInAnySpellingAnswersTheCanonicalName() {
      assertThat(crs("point({x: 1, y: 2, crs: 'WGS-84'})")).isEqualTo("wgs-84");
      assertThat(crs("point({x: 1, y: 2, z: 3, crs: 'WGS-84-3D'})")).isEqualTo("wgs-84-3d");
      assertThat(crs("point({x: 1, y: 2, z: 3, crs: 'Cartesian-3D'})")).isEqualTo("cartesian-3d");
      assertThat(crs("point({x: 1, y: 2, srid: 4326})")).isEqualTo("wgs-84");
      assertThat(crs("point({x: 1, y: 2, z: 3, srid: 4979})")).isEqualTo("wgs-84-3d");
      assertThat(crs("point({x: 1, y: 2, z: 3, srid: 9157})")).isEqualTo("cartesian-3d");
    }

    @Test
    void theCommonEndsWithPatternWorks() {
      final Result row = single("RETURN point({longitude: 1, latitude: 2, height: 3}).crs ENDS WITH '-3d' AS geo3d, "
          + "point({x: 1, y: 2, z: 3}).crs ENDS WITH '-3d' AS cart3d, point({x: 1, y: 2}).crs ENDS WITH '-3d' AS cart2d");
      assertThat(row.<Boolean>getProperty("geo3d")).isTrue();
      assertThat(row.<Boolean>getProperty("cart3d")).isTrue();
      assertThat(row.<Boolean>getProperty("cart2d")).isFalse();
    }

    /**
     * Points written before the fix carry the old spelling in the database: the functions reading a crs still recognise them.
     */
    @Test
    void aPointStoredWithTheOldSpellingIsStillGeographic() {
      final Map<String, Object> oldPoint = Map.of("longitude", 12.4964, "latitude", 41.9028, "x", 12.4964, "y", 41.9028, "crs",
          "WGS-84", "srid", 4326);
      final Map<String, Object> newPoint = Map.of("longitude", 9.19, "latitude", 45.4642, "x", 9.19, "y", 45.4642, "crs",
          "wgs-84", "srid", 4326);
      try (final ResultSet rs = database.query("opencypher",
          "RETURN point.distance($a, $b) AS mixed, point.distance(point({longitude: 12.4964, latitude: 41.9028}), "
              + "point({longitude: 9.19, latitude: 45.4642})) AS fresh, "
              + "point.withinBBox($a, point({longitude: 12, latitude: 41}), point({longitude: 13, latitude: 42})) AS inside",
          Map.of("a", oldPoint, "b", newPoint))) {
        final Result row = rs.next();
        final double fresh = row.<Number>getProperty("fresh").doubleValue();
        // geographic distance in metres (Rome-Milan is ~477 km), not a cartesian one in degrees
        assertThat(fresh).isBetween(470_000.0, 490_000.0);
        assertThat(row.<Number>getProperty("mixed").doubleValue()).isEqualTo(fresh);
        assertThat(row.<Boolean>getProperty("inside")).isTrue();
      }
    }

    @Test
    void aPointStoredWithTheOldSpellingEqualsTheSamePointBuiltNow() {
      final Map<String, Object> oldPoint = Map.of("longitude", 1.5, "latitude", 2.5, "x", 1.5, "y", 2.5, "crs", "WGS-84", "srid", 4326);
      try (final ResultSet rs = database.query("opencypher", "RETURN $p = point({longitude: 1.5, latitude: 2.5}) AS same, "
          + "$p = point({longitude: 1.5, latitude: 9.0}) AS other, $p <> point({longitude: 1.5, latitude: 2.5}) AS differs",
          Map.of("p", oldPoint))) {
        final Result row = rs.next();
        assertThat(row.<Boolean>getProperty("same")).isTrue();
        assertThat(row.<Boolean>getProperty("other")).isFalse();
        assertThat(row.<Boolean>getProperty("differs")).isFalse();
      }
      // an ordinary map with a crs key that names no reference system still compares its strings exactly
      assertThat(single("RETURN {crs: 'abc'} = {crs: 'ABC'} AS same").<Boolean>getProperty("same")).isFalse();
      // ... and so does one naming a reference system without being a point
      assertThat(single("RETURN {crs: 'WGS-84'} = {crs: 'wgs-84'} AS same").<Boolean>getProperty("same")).isFalse();
    }

    @Test
    void aGeographicCrsMapCarryingOnlyXAndYIsReadByXAndY() {
      final Result row = single("RETURN point.withinBBox({x: 12.5, y: 41.9, crs: 'wgs-84'}, point({longitude: 12, latitude: 41}), "
          + "point({longitude: 13, latitude: 42})) AS inside");
      assertThat(row.<Boolean>getProperty("inside")).isTrue();
    }

    private String crs(final String pointExpression) {
      return single("RETURN " + pointExpression + ".crs AS crs").getProperty("crs");
    }

    private Result single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next();
      }
    }
  }

  /**
   * Regression test for issue #11690: a WGS-84 point with a latitude outside [-90, 90] is a client error, while the
   * longitude is wrapped into [-180, 180] as Neo4j does. Cartesian points accept any coordinate.
   */
  @Nested
  class Issue11690Wgs84Range extends TestHelper {

    private Map<?, ?> point(final String expression) {
      try (final ResultSet rs = database.command("opencypher", "RETURN " + expression + " AS p")) {
        return (Map<?, ?>) rs.next().getProperty("p");
      }
    }

    @Test
    void latitudeBoundariesAreAccepted() {
      assertThat(point("point({latitude: 90.0, longitude: 0.0})").get("latitude")).isEqualTo(90.0);
      assertThat(point("point({latitude: -90.0, longitude: 0.0})").get("latitude")).isEqualTo(-90.0);
      assertThat(point("point({latitude: 90.0, longitude: 0.0, height: 5.0})").get("srid")).isEqualTo(4979);
    }

    @Test
    void latitudeOutOfRangeIsRejected() {
      for (final String expression : new String[] { "point({latitude: 91.0, longitude: 0.0})",
          "point({latitude: -91.0, longitude: 0.0})", "point({latitude: 91.0, longitude: 0.0, height: 1.0})",
          "point({x: 0.0, y: 91.0, crs: 'wgs-84'})", "point({x: 0.0, y: -91.0, srid: 4326})",
          "point({x: 0.0, y: 91.0, z: 1.0, srid: 4979})", "point(0.0, 91.0)" })
        assertThatThrownBy(() -> point(expression)).as(expression).isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("latitude");
    }

    @Test
    void latitudeOutOfRangeFromParameterIsRejected() {
      assertThatThrownBy(() -> database.command("opencypher", "RETURN point({latitude: $lat, longitude: 0.0}) AS p",
          Map.of("lat", 91.0)).next()).isInstanceOf(CommandSemanticException.class);
    }

    @Test
    void longitudeIsWrappedLikeNeo4j() {
      assertThat(point("point({latitude: 0.0, longitude: 180.0})").get("longitude")).isEqualTo(180.0);
      assertThat(point("point({latitude: 0.0, longitude: -180.0})").get("longitude")).isEqualTo(-180.0);
      final Map<?, ?> p = point("point({latitude: 0.0, longitude: 181.0})");
      assertThat(p.get("longitude")).isEqualTo(-179.0);
      assertThat(p.get("x")).isEqualTo(-179.0);
      assertThat(point("point({latitude: 0.0, longitude: -541.0})").get("longitude")).isEqualTo(179.0);
      assertThat(point("point({x: 181.0, y: 0.0, crs: 'wgs-84'})").get("x")).isEqualTo(-179.0);
    }

    @Test
    void longitudeIsWrappedOnThePositionalAndSrid4979Forms() {
      final Map<?, ?> positional = point("point(181.0, 0.0)");
      assertThat(positional.get("longitude")).isEqualTo(-179.0);
      assertThat(positional.get("x")).isEqualTo(-179.0);
      assertThat(point("point({x: 181.0, y: 0.0, z: 1.0, srid: 4979})").get("x")).isEqualTo(-179.0);
      // whole-turn boundaries: 540 wraps to 180 and -540 to -180
      assertThat(point("point(540.0, 0.0)").get("longitude")).isEqualTo(180.0);
      assertThat(point("point(-540.0, 0.0)").get("longitude")).isEqualTo(-180.0);
      assertThat(point("point({latitude: 0.0, longitude: 540.0})").get("longitude")).isEqualTo(180.0);
    }

    @Test
    void cartesianAcceptsAnyCoordinate() {
      final Map<?, ?> p = point("point({x: 500.0, y: -91.0})");
      assertThat(p.get("x")).isEqualTo(500.0);
      assertThat(p.get("y")).isEqualTo(-91.0);
      assertThat(point("point({x: 0.0, y: 1000.0, z: 1.0})").get("y")).isEqualTo(1000.0);
    }
  }

  /**
   * Issue #11949: a point is the map point() returns, so it was ordered among the maps (by size), before lists and paths. The
   * openCypher order is MAP < NODE < RELATIONSHIP < LIST < PATH < POINT < temporal values < DURATION < STRING < BOOLEAN < NUMBER
   * < NULL, for ORDER BY and for min() / max() alike.
   */
  @Nested
  class PointOrderability extends TestHelper {

    private static final String MIXED = "[date('2020-01-01'), point({x: 1, y: 2}), [1], {a: 1}, 'b']";

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1})-[:R]->(:A {k: 2})"));
    }

    // Regression: #11949
    @Test
    void orderByPutsAPointAfterListsAndPathsAndBeforeTemporals() {
      assertThat(kinds("UNWIND " + MIXED + " AS x RETURN valueType(x) AS t ORDER BY x"))
          .containsExactly("MAP", "LIST", "POINT", "DATE", "STRING");
      assertThat(kinds("UNWIND " + MIXED + " AS x RETURN valueType(x) AS t ORDER BY x DESC"))
          .containsExactly("STRING", "DATE", "POINT", "LIST", "MAP");
      assertThat(kinds("MATCH p = (:A)-[:R]->(:A) UNWIND [point({x: 1, y: 2}), p, [1], date('2020-01-01')] AS x "
          + "RETURN valueType(x) AS t ORDER BY x")).containsExactly("LIST", "PATH", "POINT", "DATE");
      // A point and a map with as many entries were ordered as two maps, by their sorted keys: crs < z1 put the point first
      assertThat(kinds("UNWIND [point({x: 1, y: 2}), {z1: 1, z2: 2, z3: 3, z4: 4}] AS x RETURN valueType(x) AS t ORDER BY x"))
          .containsExactly("MAP", "POINT");
    }

    // Regression: #11949
    @Test
    void minAndMaxFollowTheSameOrder() {
      assertThat(kinds("UNWIND [point({x: 1, y: 2}), [1]] AS x RETURN valueType(min(x)) AS t")).containsExactly("LIST");
      assertThat(kinds("UNWIND [point({x: 1, y: 2}), [1]] AS x RETURN valueType(max(x)) AS t")).containsExactly("POINT");
      assertThat(kinds("UNWIND [point({x: 1, y: 2}), date('2020-01-01')] AS x RETURN valueType(min(x)) AS t"))
          .containsExactly("POINT");
      assertThat(kinds("UNWIND [point({x: 1, y: 2}), {a: 1}] AS x RETURN valueType(max(x)) AS t")).containsExactly("POINT");
      assertThat(kinds("RETURN valueType(coll.min([point({x: 1, y: 2}), [1]])) AS t")).containsExactly("LIST");
      assertThat(kinds("RETURN valueType(coll.max([point({x: 1, y: 2}), [1], {a: 1}])) AS t")).containsExactly("POINT");
    }

    // Regression: #11949
    @Test
    void pointsKeepTheirOrderAmongThemselves() {
      final String points = "[point({x: 2, y: 1}), point({x: 1, y: 5}), point({x: 1, y: 2})]";
      assertThat(coordinates("UNWIND " + points + " AS p RETURN p.x AS x, p.y AS y ORDER BY p"))
          .containsExactly(List.of(1.0, 2.0), List.of(1.0, 5.0), List.of(2.0, 1.0));
      assertThat(coordinates("UNWIND " + points + " AS p RETURN p.x AS x, p.y AS y ORDER BY p DESC"))
          .containsExactly(List.of(2.0, 1.0), List.of(1.0, 5.0), List.of(1.0, 2.0));
      assertThat(coordinates("UNWIND " + points + " AS p WITH min(p) AS p RETURN p.x AS x, p.y AS y"))
          .containsExactly(List.of(1.0, 2.0));
      assertThat(coordinates("UNWIND " + points + " AS p WITH max(p) AS p RETURN p.x AS x, p.y AS y"))
          .containsExactly(List.of(2.0, 1.0));
    }

    // Regression: #11949
    /**
     * A Java map whose keys cannot be compared with a String (a TreeMap with Integer keys) threw ClassCastException from the
     * point-shape lookup of "crs"; it is a map, ordered among the maps by size as before.
     */
    @Test
    void aMapWithNonStringKeysStaysAComparableMap() {
      final TreeMap<Integer, String> integerKeys = new TreeMap<>(Map.of(1, "x"));
      assertThat(CypherFunctionHelper.cypherTypeRank(integerKeys)).isZero();
      assertThat(CypherFunctionHelper.cypherCompare(integerKeys, Map.of("a", 1, "b", 2))).isNegative();
      assertThat(CypherFunctionHelper.cypherCompare(Map.of("a", 1, "b", 2), integerKeys)).isPositive();

      try (final ResultSet rs = database.query("opencypher", "UNWIND $maps AS m RETURN size(keys(m)) AS n ORDER BY m",
          Map.of("maps", List.of(Map.of("a", 1, "b", 2), integerKeys)))) {
        assertThat(rs.stream().map(r -> r.<Number>getProperty("n").intValue()).toList()).containsExactly(1, 2);
      }
    }

    private List<String> kinds(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        // valueType() answers e.g. "LIST<INTEGER NOT NULL> NOT NULL": the type name is its first word
        return rs.stream().map(r -> r.<String>getProperty("t").split("[ <]")[0]).toList();
      }
    }

    private List<List<Double>> coordinates(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.stream()
            .map(r -> List.of(r.<Number>getProperty("x").doubleValue(), r.<Number>getProperty("y").doubleValue())).toList();
      }
    }
  }

  /**
   * Issue #12274: ORDER BY, min() and max() ordered points as maps (WGS-84 by latitude first, CRS by key count), and two equal
   * points were not {@code <=} each other. Expected values are the ones Neo4j 5 returns.
   */
  @Nested
  class PointOrder extends TestHelper {

    private static final String WGS84 = "[point({longitude:10,latitude:5}), point({longitude:-10,latitude:1}), point({longitude:0,latitude:9})]";

    private Object value(final String statement) {
      try (final ResultSet rs = database.query("opencypher", statement)) {
        return rs.next().getProperty("v");
      }
    }

    // Regression: #12274
    @Test
    void orderByWgs84ByLongitudeFirst() {
      assertThat(value("UNWIND " + WGS84 + " AS p WITH p ORDER BY p RETURN collect(p.longitude) AS v"))
          .isEqualTo(List.of(-10.0, 0.0, 10.0));
      assertThat(value("UNWIND [point({longitude:10,latitude:5,height:0}), point({longitude:-10,latitude:1,height:9}), "
          + "point({longitude:0,latitude:9,height:3})] AS p WITH p ORDER BY p RETURN collect(p.longitude) AS v"))
          .isEqualTo(List.of(-10.0, 0.0, 10.0));
    }

    // Regression: #12274
    @Test
    void orderByCrs() {
      assertThat(value("UNWIND [point({x:1,y:1}), point({x:1,y:1,z:0}), point({longitude:0,latitude:0}), "
          + "point({longitude:0,latitude:0,height:0})] AS p WITH p ORDER BY p RETURN collect(p.srid) AS v"))
          .isEqualTo(List.of(4326, 4979, 7203, 9157));
    }

    // Regression: #12274
    // A point of a crs name that is not one of the four Neo4j defines carries no srid (ArcadeDB keeps it as given): it sorts after the
    // points of a known srid
    @Test
    void aPointOfAnUnknownCrsSortsLast() {
      assertThat(value("UNWIND [point({x:1,y:1,crs:'custom'}), point({x:1,y:1}), point({longitude:0,latitude:0})] AS p "
          + "WITH p ORDER BY p RETURN collect(p.crs) AS v")).isEqualTo(List.of("wgs-84", "cartesian", "custom"));
      assertThat(value("UNWIND [point({x:1,y:1,crs:'custom'}), point({x:1,y:1}), point({longitude:0,latitude:0})] AS p "
          + "WITH p ORDER BY p DESC RETURN collect(p.crs) AS v")).isEqualTo(List.of("custom", "cartesian", "wgs-84"));
    }

    // Regression: #12274
    // Two unknown crs names carry no srid to tell them apart: the name does, so the order of equal coordinates does not depend on the
    // order of the input
    @Test
    void pointsOfDifferentUnknownCrsOrderByTheirName() {
      for (final String list : List.of("[point({x:1,y:1,crs:'b'}), point({x:1,y:1,crs:'a'})]",
          "[point({x:1,y:1,crs:'a'}), point({x:1,y:1,crs:'b'})]")) {
        assertThat(value("UNWIND " + list + " AS p WITH p ORDER BY p RETURN collect(p.crs) AS v")).isEqualTo(List.of("a", "b"));
        assertThat(value("UNWIND " + list + " AS p WITH min(p) AS lo, max(p) AS hi RETURN [lo.crs, hi.crs] AS v")).isEqualTo(List.of("a", "b"));
      }
      // The system comes before the coordinates: all the points of one name sort together
      assertThat(value("UNWIND [point({x:5,y:5,crs:'a'}), point({x:1,y:1,crs:'b'}), point({x:9,y:9,crs:'a'})] AS p "
          + "WITH p ORDER BY p RETURN collect([p.crs, p.x]) AS v")).isEqualTo(List.of(List.of("a", 5.0), List.of("a", 9.0), List.of("b", 1.0)));
    }

    // Regression: #12274
    // Equal srid, x and y: the points of one srid order by z
    @Test
    void pointsOfOneCrsTieBreakByZ() {
      assertThat(value("UNWIND [point({x:1,y:1,z:5}), point({x:1,y:1,z:2}), point({x:0,y:9,z:7})] AS p "
          + "WITH p ORDER BY p RETURN collect(p.z) AS v")).isEqualTo(List.of(7.0, 2.0, 5.0));
      // A point-shaped map written as a literal may lack the z of its srid: the missing z sorts before a present one
      assertThat(value("UNWIND [{crs:'cartesian', srid:7203, x:1, y:1, z:3}, {crs:'cartesian', srid:7203, x:1, y:1}] AS p "
          + "WITH p ORDER BY p RETURN collect(p.z IS NULL) AS v")).isEqualTo(List.of(true, false));
    }

    // Regression: #12274
    // Points read back from a stored property order as the points they were written as
    @Test
    void storedPointsOrderAsPoints() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Place {name:'a', loc: point({longitude:10,latitude:5})})");
        database.command("opencypher", "CREATE (:Place {name:'b', loc: point({longitude:-10,latitude:1})})");
        database.command("opencypher", "CREATE (:Place {name:'c', loc: point({longitude:0,latitude:9})})");
      });
      assertThat(value("MATCH (n:Place) WITH n ORDER BY n.loc RETURN collect(n.name) AS v")).isEqualTo(List.of("b", "c", "a"));
      assertThat(value("MATCH (n:Place) WITH n ORDER BY n.loc DESC RETURN collect(n.name) AS v")).isEqualTo(List.of("a", "c", "b"));
      assertThat(value("MATCH (n:Place) WITH min(n.loc) AS m, max(n.loc) AS M RETURN [m.longitude, M.longitude] AS v"))
          .isEqualTo(List.of(-10.0, 10.0));
    }

    // Regression: #12274
    @Test
    void minAndMax() {
      assertThat(value("UNWIND " + WGS84 + " AS p WITH min(p) AS m, max(p) AS M RETURN [m.longitude, M.longitude] AS v"))
          .isEqualTo(List.of(-10.0, 10.0));
      assertThat(value("UNWIND [point({x:1,y:1}), point({longitude:0,latitude:0})] AS p WITH min(p) AS m, max(p) AS M "
          + "RETURN [m.srid, M.srid] AS v")).isEqualTo(List.of(4326, 7203));
    }

    // Regression: #12274
    @Test
    void equalPointsAreLessOrEqual() {
      assertThat(value("RETURN point({x:1,y:2}) <= point({x:1,y:2}) AS v")).isEqualTo(true);
      assertThat(value("RETURN point({longitude:1,latitude:2}) >= point({longitude:1,latitude:2}) AS v")).isEqualTo(true);
      assertThat(value("RETURN point({x:1,y:2}) <= point({x:1,y:3}) AS v")).isNull();
      assertThat(value("RETURN point({x:1,y:2}) < point({x:1,y:3}) AS v")).isNull();
    }

    // Regression: #12274
    @Test
    void ordinaryMapsAreNotPointsUnderInclusiveComparison() {
      assertThat(value("RETURN {x:1,y:2} <= {x:1,y:2} AS v")).isEqualTo(true);
      assertThat(value("RETURN {x:1,y:2} >= {x:1,y:2} AS v")).isEqualTo(true);
    }

    // Regression: #12274
    // A point and an ordinary map with the same keys: a map sorts before a point, so the order does not depend on the input order
    @Test
    void mapsSortBeforePointsWhateverTheInputOrder() {
      final String a = "{crs:'wgs-84', srid:4326, x:0, y:0}";
      final String b = "{crs:'cartesian', srid:7203, x:0, y:0}";
      final String m = "{crs:'middle', srid:0, x:'text', y:0}";
      for (final String list : List.of("[" + a + "," + b + "," + m + "]", "[" + b + "," + m + "," + a + "]",
          "[" + m + "," + a + "," + b + "]")) {
        assertThat(value("UNWIND " + list + " AS p WITH min(p) AS lo, max(p) AS hi RETURN [lo.crs, hi.crs] AS v"))
            .isEqualTo(List.of("middle", "cartesian"));
        assertThat(value("UNWIND " + list + " AS p WITH p ORDER BY p RETURN collect(p.crs) AS v"))
            .isEqualTo(List.of("middle", "wgs-84", "cartesian"));
      }
      // Two ordinary maps keep the map order: size first
      assertThat(value("UNWIND [{x:1, y:2, k:3}, {x:9}] AS p WITH p ORDER BY p RETURN collect(p.x) AS v")).isEqualTo(List.of(9L, 1L));
    }

    // Regression: #12274
    // A Java parameter map may be sorted by keys that are not strings (a TreeMap of Integer): looking a String key up in it throws a
    // ClassCastException, which the point check must not let out of the map order and the inclusive comparison (#11657 orders such maps)
    @Test
    void aMapWithNonStringKeysIsNotAPoint() {
      final TreeMap<Integer, Integer> integerKeys = new TreeMap<>(Map.of(1, 10));
      try (final ResultSet rs = database.query("opencypher", "UNWIND $maps AS m WITH m ORDER BY m RETURN size(keys(m)) AS v",
          Map.of("maps", List.of(Map.of("a", 1, "b", 2), integerKeys)))) {
        assertThat(rs.stream().map(r -> r.<Number>getProperty("v").intValue()).toList()).containsExactly(1, 2);
      }
      try (final ResultSet rs = database.query("opencypher", "RETURN $a <= $b AS v",
          Map.of("a", integerKeys, "b", new TreeMap<>(integerKeys)))) {
        assertThat(rs.next().<Object>getProperty("v")).isEqualTo(true);
      }
    }
  }

  /**
   * Issue #12276: point() built a WGS-84 point without longitude, latitude and height from x/y and a geographic srid or crs,
   * built a WGS-84 point from a map holding both coordinate styles, and accepted non-finite coordinates and incomplete maps.
   * Expected values are the ones Neo4j 5 returns.
   */
  @Nested
  class PointConstruction extends TestHelper {

    private Object query(final String statement) {
      try (final ResultSet rs = database.query("opencypher", statement)) {
        return rs.next().getProperty("v");
      }
    }

    private Object value(final String expression) {
      return query("RETURN " + expression + " AS v");
    }

    private void assertRefused(final String expression, final String message) {
      assertThatThrownBy(() -> value(expression)).hasMessageContaining(message);
    }

    // Regression: #12276
    @Test
    void geographicSridWithXYHasLongitudeAndLatitude() {
      assertThat(value("point({x: 1, y: 2, srid: 4326}).longitude")).isEqualTo(1.0);
      assertThat(value("point({x: 1, y: 2, srid: 4326}).latitude")).isEqualTo(2.0);
      assertThat(value("point({x: 1, y: 2, srid: 4326}).crs")).isEqualTo("wgs-84");
      assertThat(value("point({x: 1, y: 2, crs: 'WGS-84'}).longitude")).isEqualTo(1.0);
      assertThat(value("point({x: 1, y: 2, crs: 'WGS-84'}).crs")).isEqualTo("wgs-84");
    }

    // Regression: #12276
    @Test
    void geographic3DWithXYZHasHeight() {
      assertThat(value("point({x: 1, y: 2, z: 3, crs: 'wgs-84-3d'}).height")).isEqualTo(3.0);
      assertThat(value("point({x: 1, y: 2, z: 3, srid: 4979}).height")).isEqualTo(3.0);
      assertThat(value("point({x: 1, y: 2, z: 3, srid: 4979}).z")).isEqualTo(3.0);
      assertThat(value("point({x: 1, y: 2, z: 3, srid: 4979}).longitude")).isEqualTo(1.0);
      assertThat(value("point({x: 1, y: 2, z: 3, srid: 4979}).crs")).isEqualTo("wgs-84-3d");
    }

    // Regression: #12276
    // The two ways to spell the same WGS-84 point build the same point, key for key
    @Test
    void aGeographicPointFromXYEqualsTheOneFromLongitudeLatitude() {
      assertThat(value("point({x: 1, y: 2, srid: 4326})")).isEqualTo(value("point({longitude: 1, latitude: 2})"));
      assertThat(value("point({x: 1, y: 2, crs: 'wgs-84'})")).isEqualTo(value("point({longitude: 1, latitude: 2})"));
      assertThat(value("point({x: 1, y: 2, z: 3, srid: 4979})")).isEqualTo(value("point({longitude: 1, latitude: 2, height: 3})"));
      assertThat(value("point({x: 1, y: 2, z: 3, crs: 'wgs-84-3d'})")).isEqualTo(value("point({longitude: 1, latitude: 2, z: 3})"));
      assertThat(value("point.distance(point({x: 1, y: 2, srid: 4326}), point({longitude: 1, latitude: 2}))")).isEqualTo(0.0);
    }

    // Regression: #12276
    // The longitude wraps and the latitude is checked on the x/y spelling too
    @Test
    void geographicXYWrapsLongitudeAndChecksLatitude() {
      assertThat(value("point({x: 181, y: 2, srid: 4326}).longitude")).isEqualTo(-179.0);
      assertThat(value("point({x: 181, y: 2, srid: 4326}).x")).isEqualTo(-179.0);
      assertRefused("point({x: 1, y: 91, srid: 4326})", "invalid latitude");
    }

    // Regression: #12276
    // A longitude far outside the range wraps by the exact remainder of whole turns: dividing by 360 and multiplying back lost
    // every digit of it (1e20 became 0.0)
    @Test
    void aHugeLongitudeWrapsByTheRemainderOfWholeTurns() {
      assertThat(value("point({x: 1e20, y: 2, srid: 4326}).longitude")).isEqualTo(-80.0);
      assertThat(value("point({longitude: 1e20, latitude: 2}).longitude")).isEqualTo(-80.0);
      assertThat(value("point({longitude: -1e20, latitude: 2}).longitude")).isEqualTo(80.0);
      assertThat(value("point({longitude: 540, latitude: 2}).longitude")).isEqualTo(180.0);
      assertThat(value("point({longitude: -540, latitude: 2}).longitude")).isEqualTo(-180.0);
      assertThat(value("point({longitude: 360, latitude: 2}).longitude")).isEqualTo(0.0);
      assertThat(value("point({longitude: -360, latitude: 2}).longitude")).isEqualTo(0.0);
      assertThat(value("point({longitude: -181, latitude: 2}).longitude")).isEqualTo(179.0);
    }

    // Regression: #12276
    @Test
    void geographicSridKeepsTheDimensionCheck() {
      assertRefused("point({x: 1, y: 2, z: 3, srid: 4326})", "do not match the dimension of srid 4326");
      assertRefused("point({x: 1, y: 2, srid: 4979})", "do not match the dimension of srid 4979");
      assertRefused("point({x: 1, y: 2, srid: 4326, crs: 'cartesian'})", "do not match");
    }

    // Regression: #12276
    // The coordinates of a geographic point built from x/y are the ones a query reads back from the stored property
    @Test
    void aStoredGeographicPointBuiltFromXYReadsLongitudeLatitudeAndHeight() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Place {name: 'a', loc: point({x: 1, y: 2, srid: 4326})})");
        database.command("opencypher", "CREATE (:Place {name: 'b', loc: point({x: 4, y: 5, z: 6, crs: 'wgs-84-3d'})})");
      });
      assertThat(query("MATCH (n:Place {name: 'a'}) RETURN [n.loc.longitude, n.loc.latitude] AS v")).isEqualTo(List.of(1.0, 2.0));
      assertThat(query("MATCH (n:Place {name: 'b'}) RETURN [n.loc.longitude, n.loc.latitude, n.loc.height] AS v"))
          .isEqualTo(List.of(4.0, 5.0, 6.0));
    }

    // Regression: #12276
    @Test
    void xyWinsOverLongitudeLatitude() {
      assertThat(value("point({x: 1, y: 2, latitude: 3, longitude: 4}).crs")).isEqualTo("cartesian");
      assertThat(value("point({x: 1, y: 2, latitude: 3, longitude: 4}).x")).isEqualTo(1.0);
      assertThat(value("point({x: 1, y: 2, latitude: 3, longitude: 4}).y")).isEqualTo(2.0);
      // a geographic crs asked for by name still builds the point from x/y
      assertThat(value("point({x: 1, y: 2, latitude: 3, longitude: 4, crs: 'wgs-84'}).longitude")).isEqualTo(1.0);
      assertThat(value("point({x: 1, y: 2, latitude: 3, longitude: 4, crs: 'wgs-84'}).latitude")).isEqualTo(2.0);
    }

    // Regression: #12276
    // z wins over height when a map holds both; a null z makes the whole point null, as in Neo4j (issue #14064)
    @Test
    void zWinsOverHeight() {
      assertThat(value("point({x: 1, y: 2, z: 3, height: 4, srid: 4979}).height")).isEqualTo(3.0);
      assertThat(value("point({longitude: 1, latitude: 2, z: 3, height: 4}).height")).isEqualTo(3.0);
      assertThat(value("point({longitude: 1, latitude: 2, z: 3, height: 4}).z")).isEqualTo(3.0);
      assertThat(value("point({longitude: 1, latitude: 2, height: 4}).z")).isEqualTo(4.0);
      assertThat(value("point({longitude: 1, latitude: 2, z: null, height: 4})")).isNull();
    }

    // Regression: #12276
    @Test
    void nonFiniteCoordinatesAreRefused() {
      assertRefused("point({x: 1/0.0, y: 2}).x", "non-finite");
      assertRefused("point({x: 0.0/0.0, y: 2}).x", "non-finite");
      assertRefused("point({x: 1, y: -1/0.0})", "non-finite");
      assertRefused("point({longitude: 1/0.0, latitude: 2})", "non-finite");
      assertRefused("point({longitude: 1, latitude: 0.0/0.0})", "non-finite");
      assertRefused("point({x: 1, y: 2, z: -1/0.0})", "non-finite");
      assertRefused("point({longitude: 1, latitude: 2, height: 0.0/0.0})", "non-finite");
      assertRefused("point(1/0.0, 2)", "non-finite");
      assertRefused("point({x: 1/0.0, y: 2, srid: 4326})", "non-finite");
      assertRefused("point.distance(point({x: 1/0.0, y: 2}), point({x: 0, y: 0}))", "non-finite");
    }

    // Regression: #12276
    @Test
    void incompleteMapIsRefused() {
      assertRefused("point({x: 1})", "is not describing a valid point");
      assertRefused("point({y: 1})", "is not describing a valid point");
      assertRefused("point({latitude: 1})", "is not describing a valid point");
      assertRefused("point({longitude: 1})", "is not describing a valid point");
      assertRefused("point({x: 1, longitude: 2, latitude: 3})", "is not describing a valid point");
      // a key that is present with a null is still a null point, as before, whether or not its partner is there: only a
      // key the map lacks makes it invalid
      assertThat(value("point({x: null, y: 2})")).isNull();
      assertThat(value("point({longitude: 1, latitude: null})")).isNull();
      assertThat(value("point({x: null})")).isNull();
      assertThat(value("point({y: null})")).isNull();
      assertThat(value("point({longitude: null})")).isNull();
      assertThat(value("point({latitude: null})")).isNull();
      assertThat(value("point({x: 1, y: null, srid: 4326})")).isNull();
    }

    // Regression: #12276
    // The refusal names the keys, a capped and cleaned list of them: a wide map or a key with a line break must not reach the log
    @Test
    void theRefusalOfAnIncompleteMapNamesAFewKeysOnOneLine() {
      assertThatThrownBy(() -> value("point({x: 1, k1: 1, k2: 2, k3: 3, k4: 4, k5: 5, k6: 6, k7: 7, k8: 8})"))
          .hasMessageContaining("is not describing a valid point").hasMessageContaining("k3").hasMessageContaining("more")
          .hasMessageNotContaining("k8");
      assertThatThrownBy(() -> value("point({x: 1, `a\nb`: 1})")).hasMessageContaining("is not describing a valid point")
          .hasMessageNotContaining("\n");
    }

    // Regression: #12276
    // Not part of the issue and kept as it was: a numeric string is still a coordinate (#4305)
    @Test
    void aNumericStringCoordinateIsStillConverted() {
      assertThat(value("point({x: '1', y: 2}).x")).isEqualTo(1.0);
      assertThat(value("point({x: '1', y: 2, srid: 4326}).longitude")).isEqualTo(1.0);
    }
  }

  /**
   * Issue #12273: point.distance() and point.withinBBox() ignored the height/z of 3D points and point.distance() used a
   * different Earth radius than Neo4j. Expected values are the ones Neo4j 5 returns.
   */
  @Nested
  class PointDistance3d extends TestHelper {

    private Object value(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
        return rs.next().getProperty("v");
      }
    }

    private double distance(final String expression) {
      return ((Number) value(expression)).doubleValue();
    }

    // Regression: #12273
    @Test
    void wgs84DistanceUsesNeo4jRadius() {
      assertThat(distance("point.distance(point({longitude:0,latitude:0}), point({longitude:1,latitude:1}))"))
          .isCloseTo(157425.61, within(0.01));
      assertThat(distance("point.distance(point({longitude:0,latitude:90}), point({longitude:0,latitude:-90}))"))
          .isCloseTo(20037517.77, within(0.01));
    }

    // Regression: #12273
    @Test
    void wgs843dDistanceUsesHeight() {
      assertThat(distance(
          "point.distance(point({longitude:0,latitude:0,height:0}), point({longitude:0,latitude:0,height:1000}))"))
          .isCloseTo(1000.0, within(0.001));
      assertThat(distance(
          "point.distance(point({longitude:0,latitude:0,height:0}), point({longitude:1,latitude:0,height:1000}))"))
          .isCloseTo(111332.76, within(0.01));
      assertThat(distance(
          "point.distance(point({longitude:0,latitude:0,height:6371000}), point({longitude:90,latitude:0,height:6371000}))"))
          .isCloseTo(20026302.28, within(0.01));
    }

    // Regression: #12273
    @Test
    void mixedDimensionsGiveNull() {
      assertThat(value("point.distance(point({longitude:0,latitude:0}), point({longitude:1,latitude:0,height:1000}))")).isNull();
      assertThat(value("point.distance(point({x:0,y:0,z:0}), point({x:3,y:4}))")).isNull();
      assertThat(value("point.withinBBox(point({x:1,y:1}), point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isNull();
      assertThat(value("point.withinBBox(point({x:1,y:1,z:1}), point({x:0,y:0}), point({x:2,y:2}))")).isNull();
    }

    // Regression: #12273
    @Test
    void withinBBoxChecksThirdCoordinate() {
      assertThat(value("point.withinBBox(point({x:1,y:1,z:5}), point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isEqualTo(false);
      assertThat(value(
          "point.withinBBox(point({longitude:1,latitude:1,height:50}), point({longitude:0,latitude:0,height:0}), point({longitude:2,latitude:2,height:10}))"))
          .isEqualTo(false);
      assertThat(value("point.withinBBox(point({x:1,y:1,z:1}), point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isEqualTo(true);
      assertThat(value(
          "point.withinBBox(point({longitude:1,latitude:1,height:5}), point({longitude:0,latitude:0,height:0}), point({longitude:2,latitude:2,height:10}))"))
          .isEqualTo(true);
    }

    // Regression: #12273
    // A raw map holding both height and z: withinBBox reads the same third coordinate point.distance() reads
    @Test
    void withinBBoxReadsTheThirdCoordinateLikeDistance() {
      final String raw = "{crs:'wgs-84-3d', longitude:1, latitude:1, x:1, y:1, height:50, z:5}";
      assertThat(distance("point.distance(" + raw + ", point({longitude:1,latitude:1,height:0}))")).isCloseTo(50.0, within(0.001));
      assertThat(value("point.withinBBox(" + raw
          + ", point({longitude:0,latitude:0,height:0}), point({longitude:2,latitude:2,height:10}))")).isEqualTo(false);
    }

    // Regression: #12273
    // A raw map with no crs that carries longitude/latitude and x: both functions read it as geographic, so withinBBox takes
    // the height point.distance() takes rather than calling it a Cartesian point against a geographic box
    @Test
    void withinBBoxClassifiesARawMapWithoutCrsLikeDistance() {
      final String box = ", point({longitude:0,latitude:0,height:0}), point({longitude:2,latitude:2,height:10}))";
      final String highAbove = "{longitude:1, latitude:1, x:1, y:1, height:50, z:5}";
      assertThat(distance("point.distance(" + highAbove + ", point({longitude:1,latitude:1,height:0}))")).isCloseTo(50.0,
          within(0.001));
      assertThat(value("point.withinBBox(" + highAbove + box)).isEqualTo(false);

      final String inside = "{longitude:1, latitude:1, x:1, y:1, height:5, z:50}";
      assertThat(distance("point.distance(" + inside + ", point({longitude:1,latitude:1,height:0}))")).isCloseTo(5.0, within(0.001));
      assertThat(value("point.withinBBox(" + inside + box)).isEqualTo(true);
    }

    // Regression: #12273
    // A raw Cartesian map that holds only height: point() reads height as the z of a Cartesian point, so point.distance() and
    // point.withinBBox() both take it as the third coordinate instead of one of them calling the map 2D
    @Test
    void aCartesianMapHoldingOnlyHeightIsThreeDimensionalForBothFunctions() {
      assertThat(distance("point.distance({x:0, y:0, height:0}, {x:0, y:0, height:5})")).isCloseTo(5.0, within(0.001));
      assertThat(value("point.distance({x:0, y:0, height:0}, point({x:3, y:4}))")).isNull();
      assertThat(value("point.withinBBox({x:1, y:1, height:50}, point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isEqualTo(false);
      assertThat(value("point.withinBBox({x:1, y:1, height:1}, point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isEqualTo(true);
    }

    // Regression: #12273
    // A third coordinate that is null or not a number is no third coordinate: the point is 2D, so against a 3D point there is no
    // answer. It must not raise a ClassCastException from the Cartesian branch of point.distance()
    @Test
    void aNullOrNonNumericThirdCoordinateMakesThePointTwoDimensional() {
      assertThat(value("point.distance({longitude:0, latitude:0, height:null}, point({longitude:1,latitude:0,height:1000}))")).isNull();
      assertThat(value("point.distance({x:0, y:0, z:'a'}, point({x:3,y:4,z:0}))")).isNull();
      assertThat(value("point.distance({x:0, y:0, z:null}, point({x:3,y:4,z:0}))")).isNull();
      assertThat(distance("point.distance({x:0, y:0, z:null}, point({x:3,y:4}))")).isCloseTo(5.0, within(0.001));
      assertThat(value("point.withinBBox({x:1, y:1, z:null}, point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isNull();
      assertThat(value("point.withinBBox({x:1, y:1, z:'a'}, point({x:0,y:0,z:0}), point({x:2,y:2,z:2}))")).isNull();
      assertThat(value("point.withinBBox({x:1, y:1, z:null}, point({x:0,y:0}), point({x:2,y:2}))")).isEqualTo(true);
    }
  }

  /**
   * Issue #14064: {@code point()} of a map holding a null value under any key, an optional component or an unknown key, is
   * null, as in Neo4j ("If any argument provided to point() is null, null will be returned"), and that is decided before any
   * other validation of the map. A null optional component used to be dropped, and a null srid refused.
   */
  @Nested
  class Issue14064PointNullComponent extends TestHelper {

    private Object value(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
        return rs.next().getProperty("v");
      }
    }

    // Regression: #14064
    @Test
    void aNullOptionalComponentIsANullPoint() {
      assertThat(value("point({x: 1, y: 2, z: null})")).isNull();
      assertThat(value("point({x: 1, y: 2, z: 3, crs: null})")).isNull();
      assertThat(value("point({x: 1, y: 2, srid: null})")).isNull();
      assertThat(value("point({x: 1, y: 2, height: null})")).isNull();
      assertThat(value("point({longitude: 1, latitude: 2, height: null})")).isNull();
      assertThat(value("point({longitude: 1, latitude: 2, z: null})")).isNull();
      assertThat(value("point({longitude: 1, latitude: 2, crs: null})")).isNull();
      assertThat(value("point({longitude: 1, latitude: 2, srid: null})")).isNull();
    }

    // Regression: #14064
    @Test
    void aNullUnderAnUnknownKeyIsANullPoint() {
      assertThat(value("point({x: 1, y: 2, foo: null})")).isNull();
      assertThat(value("point({longitude: 1, latitude: 2, foo: null})")).isNull();
    }

    // Regression: #14064
    /** The null is decided before the map is validated: an invalid value, a missing coordinate, a duplicate field. */
    @Test
    void theNullIsDecidedBeforeAnyOtherCheck() {
      assertThat(value("point({x: null, y: 'a'})")).isNull();
      assertThat(value("point({x: 1, y: 2, srid: 'a', z: null})")).isNull();
      assertThat(value("point({y: 2, z: null})")).isNull();
      assertThat(value("point({foo: null})")).isNull();
      assertThat(value("point({x: 1, X: null, y: 2})")).isNull();
    }

    // Regression: #14064
    /** The controls: an unknown key with a value is still ignored, and a complete map still builds its point. */
    @Test
    void aMapWithoutNullStillBuildsItsPoint() {
      assertThat(value("point({x: 1, y: 2, foo: 3}).crs")).isEqualTo("cartesian");
      assertThat(value("point({x: 1, y: 2, z: 3}).z")).isEqualTo(3.0);
      assertThat(value("point({longitude: 1, latitude: 2, height: 3}).crs")).isEqualTo("wgs-84-3d");
      assertThatThrownBy(() -> value("point({x: 1, y: 2, srid: 'a'})")).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("srid");
    }
  }

  /**
   * Issue #12604: {@code distance()} is Neo4j's old name of {@code point.distance()}, so two point values must get the same
   * answer from both: the Neo4j Earth radius and the height of a WGS-84 3D point, the Euclidean distance of two Cartesian
   * points and no answer for points that are not comparable. It reached the SQL {@code geo.distance} instead, which reads every
   * point as longitude/latitude on a 6371 km sphere and drops the third coordinate.
   */
  @Nested
  class Issue12604DistanceAlias extends TestHelper {

    private Object value(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
        return rs.next().getProperty("v");
      }
    }

    private double distance(final String expression) {
      return ((Number) value(expression)).doubleValue();
    }

    // Regression: #12604
    @Test
    void wgs84PointsAnswerWhatPointDistanceAnswers() {
      final String points = "point({longitude:0,latitude:0}), point({longitude:1,latitude:1})";
      assertThat(distance("distance(" + points + ")")).isCloseTo(157425.61, within(0.01));
      assertThat(distance("distance(" + points + ")")).isEqualTo(distance("point.distance(" + points + ")"));
    }

    // Regression: #12604
    @Test
    void wgs843dPointsCountTheirHeight() {
      assertThat(distance("distance(point({longitude:0,latitude:0,height:0}), point({longitude:0,latitude:0,height:1000}))"))
          .isCloseTo(1000.0, within(0.001));
      assertThat(distance("distance(point({longitude:0,latitude:0,height:0}), point({longitude:1,latitude:0,height:1000}))"))
          .isCloseTo(111332.76, within(0.01));
    }

    // Regression: #12604
    @Test
    void cartesianPointsAnswerTheEuclideanDistance() {
      assertThat(distance("distance(point({x:0,y:0}), point({x:3,y:4}))")).isCloseTo(5.0, within(1e-9));
      assertThat(distance("distance(point({x:500,y:0}), point({x:0,y:0}))")).isCloseTo(500.0, within(1e-9));
      assertThat(distance("distance(point({x:0,y:0,z:0}), point({x:2,y:3,z:6}))")).isCloseTo(7.0, within(1e-9));
    }

    // Regression: #12604
    @Test
    void pointsThatAreNotComparableAnswerNull() {
      assertThat(value("distance(point({x:0,y:0}), point({longitude:0,latitude:0}))")).isNull();
      assertThat(value("distance(point({longitude:0,latitude:0}), point({longitude:1,latitude:0,height:1000}))")).isNull();
      assertThat(value("distance(point({x:0,y:0,z:0}), point({x:3,y:4}))")).isNull();
      assertThat(value("distance(null, point({x:3,y:4}))")).isNull();
    }

    // Regression: #12604
    @Test
    void aUnitConvertsTheDistanceOfWgs84Points() {
      final String points = "point({longitude:0,latitude:0}), point({longitude:1,latitude:1})";
      assertThat(distance("distance(" + points + ", 'km')")).isCloseTo(157.42561, within(0.00001));
      assertThat(distance("distance(" + points + ", 'm')")).isEqualTo(distance("distance(" + points + ")"));
      assertThat(distance("distance(" + points + ", null)")).isEqualTo(distance("distance(" + points + ")"));
      assertThatThrownBy(() -> value("distance(" + points + ", 'furlongs')")).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("furlongs");
    }

    // Regression: #12604
    @Test
    void geometriesThatAreNotPointValuesKeepTheGeoDistance() {
      // the ArcadeDB extension of distance() to WKT strings is the SQL geo.distance, on its 6371 km sphere
      assertThat(distance("distance('POINT (0 0)', 'POINT (1 0)')")).isCloseTo(6371000 * Math.PI / 180, within(1e-6));
      assertThat(distance("distance('POINT (0 0)', 'POINT (1 0)', 'km')")).isCloseTo(6371 * Math.PI / 180, within(1e-9));
    }
  }

  /**
   * Issue #13570: the point a wire protocol receives as an srid and its coordinates is the very map {@code point()} builds
   * for them, key for key and in the same order, so the two are equal, hash alike and are one value to {@code DISTINCT}.
   */
  @Nested
  class PointOfSrid {
    private static final CypherPointFunction POINT = new CypherPointFunction();

    // Regression: #13570
    @Test
    void aWgs84PointIsTheMapPointBuilds() {
      final Map<String, Object> received = CypherPointFunction.ofSrid(4326, 12.5, 41.9, null);

      assertSameMap(received, point("x", 12.5, "y", 41.9, "srid", 4326));
      assertSameMap(received, point("longitude", 12.5, "latitude", 41.9));
      assertThat(received).containsEntry("longitude", 12.5).containsEntry("latitude", 41.9)
          .containsEntry("crs", CypherPointFunction.CRS_WGS84_2D).doesNotContainKey("z");
    }

    // Regression: #13570
    @Test
    void aWgs84PointWithAHeightIsTheMapPointBuilds() {
      final Map<String, Object> received = CypherPointFunction.ofSrid(4979, 12.5, 41.9, 30.0);

      assertSameMap(received, point("x", 12.5, "y", 41.9, "z", 30.0, "srid", 4979));
      assertSameMap(received, point("longitude", 12.5, "latitude", 41.9, "height", 30.0));
      assertThat(received).containsEntry("height", 30.0).containsEntry("z", 30.0)
          .containsEntry("crs", CypherPointFunction.CRS_WGS84_3D);
    }

    // Regression: #13570
    @Test
    void theLongitudeOfAWgs84PointIsWrappedAsPointWrapsIt() {
      final Map<String, Object> received = CypherPointFunction.ofSrid(4326, 181.0, 10.0, null);

      assertSameMap(received, point("x", 181.0, "y", 10.0, "srid", 4326));
      assertThat(received).containsEntry("x", -179.0).containsEntry("longitude", -179.0);
    }

    // Regression: #13570
    @Test
    void aCartesianPointIsTheMapPointBuilds() {
      final Map<String, Object> flat = CypherPointFunction.ofSrid(7203, 1.0, 2.0, null);
      assertSameMap(flat, point("x", 1.0, "y", 2.0));
      assertThat(flat).containsEntry("crs", CypherPointFunction.CRS_CARTESIAN_2D).containsEntry("srid", 7203)
          .doesNotContainKeys("longitude", "latitude", "z");

      final Map<String, Object> solid = CypherPointFunction.ofSrid(9157, 1.0, 2.0, 3.0);
      assertSameMap(solid, point("x", 1.0, "y", 2.0, "z", 3.0));
      assertThat(solid).containsEntry("crs", CypherPointFunction.CRS_CARTESIAN_3D).containsEntry("srid", 9157)
          .containsEntry("z", 3.0);
    }

    // Regression: #13570
    /** point() refuses these two; a decoder cannot, so they keep the coordinates as sent, in the plain form. */
    @Test
    void aWgs84PointThatPointWouldRefuseKeepsThePlainForm() {
      final Map<String, Object> latitudeOutOfRange = CypherPointFunction.ofSrid(4326, 10.0, 91.0, null);
      assertThat(latitudeOutOfRange).containsEntry("x", 10.0).containsEntry("y", 91.0).containsEntry("srid", 4326)
          .doesNotContainKeys("longitude", "latitude");

      final Map<String, Object> belowTheSouthPole = CypherPointFunction.ofSrid(4326, 10.0, -91.0, null);
      assertThat(belowTheSouthPole).containsEntry("y", -91.0).doesNotContainKeys("longitude", "latitude");

      final Map<String, Object> heightOnA2dSrid = CypherPointFunction.ofSrid(4326, 10.0, 20.0, 5.0);
      assertThat(heightOnA2dSrid).containsEntry("x", 10.0).containsEntry("y", 20.0).containsEntry("z", 5.0)
          .containsEntry("srid", 4326).doesNotContainKeys("longitude", "latitude", "height");

      final Map<String, Object> noHeightOnA3dSrid = CypherPointFunction.ofSrid(4979, 10.0, 20.0, null);
      assertThat(noHeightOnA3dSrid).containsEntry("x", 10.0).containsEntry("y", 20.0).containsEntry("srid", 4979)
          .doesNotContainKeys("longitude", "latitude", "height", "z");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> point(final Object... keysAndValues) {
      final Map<String, Object> argument = new LinkedHashMap<>();
      for (int i = 0; i < keysAndValues.length; i += 2)
        argument.put((String) keysAndValues[i], keysAndValues[i + 1]);
      return (Map<String, Object>) POINT.execute(new Object[] { argument }, null);
    }

    /** Equal, and with the keys in the same order: a point is serialized and rendered in the order of its map. */
    private static void assertSameMap(final Map<String, Object> actual, final Map<String, Object> expected) {
      assertThat(actual).isEqualTo(expected);
      assertThat(actual.hashCode()).isEqualTo(expected.hashCode());
      assertThat(new ArrayList<>(actual.keySet())).isEqualTo(new ArrayList<>(expected.keySet()));
    }
  }

  /**
   * toString() of a point, and the concatenation of a string with a map, as Neo4j answers them (issue #12397).
   * <p>
   * A point is a map at runtime, so toString() used to refuse it and the concatenation used to render it in the Java
   * {@code Map.toString()} form, which prints the internal keys of the point ({@code srid} included) in a shape no
   * point constructor or toString() accepts.
   */
  @Nested
  class PointToString {
    private Database database;

    @BeforeEach
    void setUp(final TestInfo testInfo) {
      final DatabaseFactory factory = new DatabaseFactory(
          "./target/databases/PointToString-" + testInfo.getTestMethod().get().getName());
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #12397
    /** A 2D cartesian point renders as the point literal, the way Neo4j renders it. */
    @Test
    void toStringRendersACartesianPoint() {
      assertThat(scalar("RETURN toString(point({x: 1, y: 2})) AS v"))
          .isEqualTo("point({x: 1.0, y: 2.0, crs: 'cartesian'})");
    }

    // Regression: #12397
    /** A WGS-84 point renders with the coordinates it was given and the name of its reference system. */
    @Test
    void toStringRendersAWgs84Point() {
      assertThat(scalar("RETURN toString(point({longitude: 1, latitude: 2})) AS v"))
          .isEqualTo("point({x: 1.0, y: 2.0, crs: 'wgs-84'})");
    }

    // Regression: #12397
    /** A 3D point renders its z coordinate too. */
    @Test
    void toStringRendersA3dPoint() {
      assertThat(scalar("RETURN toString(point({x: 1, y: 2, z: 3})) AS v"))
          .isEqualTo("point({x: 1.0, y: 2.0, z: 3.0, crs: 'cartesian-3d'})");
    }

    // Regression: #12397
    /** The coordinates are printed as the doubles they are. */
    @Test
    void toStringRendersTheCoordinatesAsDoubles() {
      assertThat(scalar("RETURN toString(point({x: 1.5, y: 2.25})) AS v"))
          .isEqualTo("point({x: 1.5, y: 2.25, crs: 'cartesian'})");
    }

    // Regression: #12397
    /** A point read back from storage renders the same way: it is the same map. */
    @Test
    void toStringRendersAPointReadBackFromStorage() {
      database.command("opencypher", "CREATE (:Place {loc: point({x: 1, y: 2})})");

      assertThat(scalar("MATCH (p:Place) RETURN toString(p.loc) AS v"))
          .isEqualTo("point({x: 1.0, y: 2.0, crs: 'cartesian'})");
    }

    // Regression: #12397
    /** A map that is not a point is still refused, as it is in Neo4j. */
    @Test
    void toStringStillRefusesAPlainMap() {
      assertThatThrownBy(() -> database.query("cypher", "RETURN toString({a: 1}) AS v").next())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("cannot convert");
    }

    // Regression: #12397
    /** Concatenating a string with a point is refused, as it is in Neo4j. */
    @Test
    void concatenatingAStringWithAPointIsRefused() {
      assertThatThrownBy(() -> database.query("cypher", "RETURN 'a' + point({x: 1, y: 2}) AS v").next())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Point");
    }

    // Regression: #12397
    /** Concatenating a string with a map is refused, as it is in Neo4j. */
    @Test
    void concatenatingAStringWithAMapIsRefused() {
      assertThatThrownBy(() -> database.query("cypher", "RETURN 'a' + {k: 1} AS v").next())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Map");
    }

    // Regression: #12397
    /** The same holds the other way round: the map comes first. */
    @Test
    void concatenatingAMapWithAStringIsRefused() {
      assertThatThrownBy(() -> database.query("cypher", "RETURN {k: 1} + 'a' AS v").next())
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Map");
    }

    // Regression: #12397
    /** The controls: concatenating two strings, or a string and a number, is untouched. */
    @Test
    void concatenatingStringsAndNumbersIsUntouched() {
      assertThat(scalar("RETURN 'a' + 'b' AS v")).isEqualTo("ab");
      assertThat(scalar("RETURN 'a' + 1 AS v")).isEqualTo("a1");
      assertThat(scalar("RETURN 1 + 'a' AS v")).isEqualTo("1a");
    }

    private String scalar(final String query) {
      final ResultSet rs = database.query("cypher", query);
      assertThat(rs.hasNext()).as("no row for: %s", query).isTrue();
      return (String) rs.next().getProperty("v");
    }
  }

  /**
   * {@code point.distance()} and {@code point.withinBBox()} of a value of the wrong kind that arrives at run time answer {@code null}, as Neo4j does,
   * instead of refusing it with a type or argument error.
   */
  // Regression: #13988
  @Nested
  class PointFunctionsOfAWrongKind extends TestHelper {
    private static final String POINT = "point({x: 1, y: 2})";

    @BeforeEach
    void createData() {
      database.command("sql", "CREATE VERTEX TYPE T13988 IF NOT EXISTS");
      database.transaction(() -> database.command("opencypher", "CREATE (:T13988 {name: 'a'})"));
    }

    private Object value(final String query) {
      try (final ResultSet result = database.query("opencypher", query)) {
        final Result row = result.next();
        return row.getProperty("v");
      }
    }

    @Test
    void distanceOfAValueThatIsNoPointIsNull() {
      for (final String x : List.of("5", "'abc'", "true", "[1, 2]", "date('2024-01-01')", "{a: 1}", "{x: 'a', y: 2}")) {
        assertThat(value("WITH " + x + " AS x RETURN point.distance(x, " + POINT + ") AS v")).as(x).isNull();
        assertThat(value("WITH " + x + " AS x RETURN point.distance(" + POINT + ", x) AS v")).as(x).isNull();
      }
      assertThat(value("MATCH (n:T13988) RETURN point.distance(n, " + POINT + ") AS v")).isNull();
    }

    @Test
    void distanceOfTwoPointsStillAnswers() {
      assertThat(value("RETURN point.distance(point({x: 0, y: 0}), point({x: 3, y: 4})) AS v")).isEqualTo(5.0);
      assertThat(value("RETURN distance(point({x: 0, y: 0}), point({x: 3, y: 4})) AS v")).isEqualTo(5.0);
    }

    @Test
    void withinBBoxOfAValueThatIsNoPointIsNull() {
      for (final String x : List.of("5", "'abc'", "true", "[1, 2]", "date('2024-01-01')", "{a: 1}", "{x: 'a', y: 2}")) {
        assertThat(value("WITH " + x + " AS x RETURN point.withinBBox(x, " + POINT + ", " + POINT + ") AS v")).as(x).isNull();
        assertThat(value("WITH " + x + " AS x RETURN point.withinBBox(" + POINT + ", x, " + POINT + ") AS v")).as(x).isNull();
        assertThat(value("WITH " + x + " AS x RETURN point.withinBBox(" + POINT + ", " + POINT + ", x) AS v")).as(x).isNull();
      }
      assertThat(value("MATCH (n:T13988) RETURN point.withinBBox(n, " + POINT + ", " + POINT + ") AS v")).isNull();
    }

    /**
     * Neo4j refuses a point function argument whose type the query text gives, before the query runs: only the value that
     * arrives at run time answers null. A map literal is a point here and stays accepted, as a null literal does.
     */
    @Test
    void aLiteralThatIsNoPointIsStillRefusedBeforeTheQueryRuns() {
      for (final String x : List.of("5", "1.5", "'abc'", "true", "[1, 2]")) {
        assertThatThrownBy(() -> value("RETURN point.distance(" + x + ", " + POINT + ") AS v")).as(x)
            .isInstanceOf(CommandSemanticException.class).hasMessageContaining("point.distance() expects a POINT");
        assertThatThrownBy(() -> value("RETURN point.withinBBox(" + POINT + ", " + POINT + ", " + x + ") AS v")).as(x)
            .isInstanceOf(CommandSemanticException.class).hasMessageContaining("point.withinBBox() expects a POINT");
      }
      assertThat(value("RETURN point.distance(null, " + POINT + ") AS v")).isNull();
      assertThat(value("RETURN point.distance({x: 1, y: 6}, " + POINT + ") AS v")).isEqualTo(4.0);
      assertThat(value("RETURN point.withinBBox({x: 1, y: 2}, {x: 0, y: 0}, " + POINT + ") AS v")).isEqualTo(true);
      // a parameter is a run-time value
      try (final ResultSet result = database.query("opencypher", "RETURN point.distance($x, " + POINT + ") AS v", Map.of("x", 5))) {
        assertThat(result.next().<Object>getProperty("v")).isNull();
      }
    }

    @Test
    void withinBBoxOfPointsStillAnswers() {
      assertThat(value("RETURN point.withinBBox(point({x: 1, y: 1}), point({x: 0, y: 0}), point({x: 2, y: 2})) AS v")).isEqualTo(true);
      assertThat(value("RETURN point.withinBBox(point({x: 3, y: 1}), point({x: 0, y: 0}), point({x: 2, y: 2})) AS v")).isEqualTo(false);
    }
  }
}
