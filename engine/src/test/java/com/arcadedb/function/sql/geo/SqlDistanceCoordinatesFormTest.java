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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * The SQL reference documents {@code distance(<x-field>, <y-field>, <x-value>, <y-value>)}, as in
 * {@code WHERE distance(x, y, 52.20472, 0.14056) <= 30}: the Haversine distance in kilometers between two coordinates written as
 * four numbers of degrees. The geo.* functions (#3510) replaced it with {@code geo.distance(<point1>, <point2>)}, and the
 * statements written for the documented form failed with "expects 2-3 arguments but got 4".
 */
class SqlDistanceCoordinatesFormTest extends TestHelper {
  // the distance in kilometers of one degree of longitude on the equator, on a sphere of 6371 km
  private static final double ONE_DEGREE_KM = 6371.0 * Math.PI / 180;

  @Test
  void fourNumbersAreTwoCoordinatesAndTheAnswerIsInKilometers() {
    assertThat(value("SELECT distance(0, 0, 0, 1) AS d")).isCloseTo(ONE_DEGREE_KM, within(1e-9));
    assertThat(value("SELECT distance(0, 0, 0, 0) AS d")).isEqualTo(0.0);
    // the first of each pair is the latitude: a degree of latitude along a meridian
    assertThat(value("SELECT distance(10, 20, 11, 20) AS d")).isCloseTo(ONE_DEGREE_KM, within(1e-9));
  }

  @Test
  void aFifthArgumentNamesTheUnitAsGeoDistanceDoes() {
    assertThat(value("SELECT distance(0, 0, 0, 1, 'km') AS d")).isCloseTo(ONE_DEGREE_KM, within(1e-9));
    assertThat(value("SELECT distance(0, 0, 0, 1, 'm') AS d")).isCloseTo(ONE_DEGREE_KM * 1000, within(1e-6));
    assertThat(value("SELECT distance(0, 0, 0, 1, 'mi') AS d")).isCloseTo(ONE_DEGREE_KM * 0.621371192, within(1e-9));
    assertThat(value("SELECT distance(0, 0, 0, 1, 'nmi') AS d")).isCloseTo(ONE_DEGREE_KM * 0.539956803, within(1e-9));
    // geo.distance reads the same two places as POINT (longitude latitude) and answers meters
    assertThat(value("SELECT distance(52.20472, 0.14056, 51.5, -0.12, 'm') AS d")).isCloseTo(
        value("SELECT geo.distance('POINT (0.14056 52.20472)', 'POINT (-0.12 51.5)') AS d"), within(1e-6));
  }

  @Test
  void theDocumentedWhereClauseSelectsThePlacesWithinThirtyKilometers() {
    database.getSchema().createDocumentType("POI");
    database.transaction(() -> {
      database.newDocument("POI").set("name", "cambridge").set("x", 52.2053).set("y", 0.1218).save();
      database.newDocument("POI").set("name", "ely").set("x", 52.3989).set("y", 0.2627).save();
      database.newDocument("POI").set("name", "london").set("x", 51.5072).set("y", -0.1276).save();
    });
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT name FROM POI WHERE distance(x, y, 52.20472, 0.14056) <= 30 ORDER BY name")) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    assertThat(names).containsExactly("cambridge", "ely");
  }

  @Test
  void aNullCoordinateAnswersNullAndAWrongArgumentIsTheCallersMistake() {
    try (final ResultSet rs = database.query("sql", "SELECT distance(null, 0, 0, 1) AS d, distance(0, 0, 0, null) AS e")) {
      final Result row = rs.next();
      assertThat((Object) row.getProperty("d")).isNull();
      assertThat((Object) row.getProperty("e")).isNull();
    }
    assertThatThrownBy(() -> value("SELECT distance(0, 0, 0, 1, 'furlong') AS d")).hasMessageContaining("Unsupported unit");
    assertThatThrownBy(() -> value("SELECT distance('a', 0, 0, 1) AS d")).hasMessageContaining("numbers of degrees");
  }

  @Test
  void aCoordinateStoredAsANumericStringIsConvertedAsBefore() {
    assertThat(value("SELECT distance('0', '0', '0', '1') AS d")).isCloseTo(ONE_DEGREE_KM, within(1e-9));

    database.getSchema().createDocumentType("StringPOI");
    database.transaction(() -> {
      database.newDocument("StringPOI").set("name", "cambridge").set("x", "52.2053").set("y", "0.1218").save();
      database.newDocument("StringPOI").set("name", "london").set("x", "51.5072").set("y", "-0.1276").save();
    });
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT name FROM StringPOI WHERE distance(x, y, 52.20472, 0.14056) <= 30 ORDER BY name")) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    assertThat(names).containsExactly("cambridge");
  }

  @Test
  void theCypherDistanceStillTakesPointsOnly() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.query("opencypher", "RETURN distance(0, 0, 0, 1) AS d")) {
        rs.next();
      }
    }).hasMessageContaining("distance");
  }

  @Test
  void theTwoPointFormIsUnchanged() {
    assertThat(value("SELECT geo.distance('POINT (0 0)', 'POINT (1 0)') AS d")).isCloseTo(ONE_DEGREE_KM * 1000, within(1e-6));
    assertThat(value("SELECT distance('POINT (0 0)', 'POINT (1 0)', 'km') AS d")).isCloseTo(ONE_DEGREE_KM, within(1e-9));
  }

  private double value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("d").doubleValue();
    }
  }
}
