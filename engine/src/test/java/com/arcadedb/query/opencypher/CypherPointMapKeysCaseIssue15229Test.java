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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15229: the map of {@code point()} is read case-insensitively, as Neo4j reads it. {@code point({X: 1, Y: 2})} was refused,
 * and a {@code Z}, {@code Height}, {@code CRS} or {@code SRID} in another letter case was silently dropped, so a 3D or WGS-84 point
 * was built as a 2D cartesian one. Two spellings of one field are a duplicate, as in Neo4j, and a key that is no field of a point is
 * still ignored.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherPointMapKeysCaseIssue15229Test extends TestHelper {

  // The lower-case spelling and every other spelling of the same map: each pair must build the same point
  private static final String[][] SPELLINGS = {
      { "{x: 1, y: 2}", "{X: 1, Y: 2}", "{X: 1, y: 2}", "{x: 1, Y: 2}" },
      { "{x: 1, y: 2, z: 3}", "{x: 1, y: 2, Z: 3}", "{X: 1, Y: 2, Z: 3}" },
      { "{longitude: 2, latitude: 1}", "{Longitude: 2, Latitude: 1}", "{LONGITUDE: 2, LATITUDE: 1}", "{longitude: 2, LaTiTuDe: 1}" },
      { "{longitude: 2, latitude: 1, height: 3}", "{longitude: 2, latitude: 1, Height: 3}", "{Longitude: 2, Latitude: 1, HEIGHT: 3}" },
      { "{x: 1, y: 2, crs: 'wgs-84'}", "{x: 1, y: 2, CRS: 'wgs-84'}", "{x: 1, y: 2, Crs: 'wgs-84'}" },
      { "{x: 1, y: 2, srid: 4326}", "{x: 1, y: 2, SRID: 4326}", "{x: 1, y: 2, Srid: 4326}" },
      { "{x: 1, y: 2, z: 3, srid: 4979}", "{x: 1, y: 2, Z: 3, SRID: 4979}" },
      { "{x: 1, y: 2, z: 3, crs: 'cartesian-3d'}", "{X: 1, Y: 2, Z: 3, CRS: 'cartesian-3d'}" },
  };

  @Test
  void everyKeyInAnotherLetterCaseBuildsTheSamePoint() {
    for (final String[] spellings : SPELLINGS) {
      final Object expected = value("point(" + spellings[0] + ")");
      assertThat(expected).as(spellings[0]).isNotNull();
      for (int i = 1; i < spellings.length; i++)
        assertThat(value("point(" + spellings[i] + ")")).as(spellings[i]).isEqualTo(expected);
    }
  }

  @Test
  void anUpperCaseZMakesA3DPoint() {
    final Map<?, ?> point = (Map<?, ?>) value("point({x: 1, y: 2, Z: 3})");
    assertThat(point.get("z")).isEqualTo(3.0);
    assertThat(point.get("crs")).isEqualTo("cartesian-3d");
    assertThat(point.get("srid")).isEqualTo(9157);
  }

  @Test
  void anUpperCaseHeightMakesAWgs843DPoint() {
    final Map<?, ?> point = (Map<?, ?>) value("point({latitude: 1.0, longitude: 2.0, Height: 3.0})");
    assertThat(point.get("height")).isEqualTo(3.0);
    assertThat(point.get("crs")).isEqualTo("wgs-84-3d");
    assertThat(point.get("srid")).isEqualTo(4979);
  }

  @Test
  void anUpperCaseCrsOrSridMakesAWgs84Point() {
    final Map<?, ?> byCrs = (Map<?, ?>) value("point({x: 1, y: 2, CRS: 'wgs-84'})");
    assertThat(byCrs.get("crs")).isEqualTo("wgs-84");
    assertThat(byCrs.get("srid")).isEqualTo(4326);
    assertThat(byCrs.get("longitude")).isEqualTo(1.0);

    final Map<?, ?> bySrid = (Map<?, ?>) value("point({x: 1, y: 2, SRID: 4326})");
    assertThat(bySrid.get("crs")).isEqualTo("wgs-84");
    assertThat(bySrid.get("srid")).isEqualTo(4326);
  }

  @Test
  void theLetterCaseOfAKeyDoesNotDecideBetweenAnErrorAndAValue() {
    // the dimension of the srid does not match the 2D coordinates: refused with either spelling, never silently a 2D point
    assertThatThrownBy(() -> value("point({x: 1, y: 2, srid: 9157})")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("do not match the dimension of srid 9157");
    assertThatThrownBy(() -> value("point({x: 1, y: 2, SRID: 9157})")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("do not match the dimension of srid 9157");
  }

  @Test
  void twoSpellingsOfOneFieldAreADuplicate() {
    for (final String map : new String[] { "{x: 1, y: 2, X: 3}", "{x: 1, y: 2, z: 3, Z: 4}", "{longitude: 1, Longitude: 2, latitude: 3}",
        "{x: 1, y: 2, srid: 7203, SRID: 7203}", "{x: 1, y: 2, crs: 'cartesian', CRS: 'cartesian'}" })
      assertThatThrownBy(() -> value("point(" + map + ")")).as(map).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Duplicate field");
  }

  @Test
  void aKeyThatIsNoFieldOfAPointIsStillIgnored() {
    final Object expected = value("point({x: 1, y: 2})");
    assertThat(value("point({x: 1, y: 2, foo: 3})")).isEqualTo(expected);
    assertThat(value("point({x: 1, y: 2, Foo: 3})")).isEqualTo(expected);
    // two spellings of a name that is no field are not a duplicate: neither is read
    assertThat(value("point({x: 1, y: 2, foo: 3, FOO: 4})")).isEqualTo(expected);
  }

  @Test
  void aMapWithoutAnyCoordinateIsStillRefused() {
    assertThatThrownBy(() -> value("point({Z: 3, CRS: 'cartesian'})")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("point() map must contain x/y or longitude/latitude properties");
  }

  @Test
  void aNullCoordinateUnderAnotherSpellingIsANullPoint() {
    assertThat(value("point({X: null, y: 2})")).isNull();
    assertThat(value("point({Longitude: 1, latitude: null})")).isNull();
  }

  @Test
  void aStoredPointKeepsItsThirdCoordinate() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Place {loc: point({x: 1, y: 2, Z: 3})})").close());
    try (final ResultSet result = database.query("opencypher", "MATCH (p:Place) RETURN p.loc.z AS z, p.loc.crs AS crs")) {
      final Result row = result.next();
      assertThat(row.<Object>getProperty("z")).isEqualTo(3.0);
      assertThat(row.<Object>getProperty("crs")).isEqualTo("cartesian-3d");
    }
  }

  @Test
  void aPointOfAnotherSpellingIsNotEqualToTheTwoDimensionalOneAndHasADistance() {
    assertThat(value("point({x: 0, y: 0, Z: 0}) = point({x: 0, y: 0})")).isEqualTo(false);
    assertThat(value("point.distance(point({x: 0, y: 0, Z: 0}), point({x: 0, y: 0, z: 10}))")).isEqualTo(10.0);
  }

  private Object value(final String expression) {
    try (final ResultSet result = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return result.next().getProperty("v");
    }
  }
}
