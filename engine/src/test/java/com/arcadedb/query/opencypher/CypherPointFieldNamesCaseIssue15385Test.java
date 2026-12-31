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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15385: the field names of a point are read case-insensitively, as Neo4j reads them. {@code point({x: 1, y: 2}).X},
 * {@code .Latitude}, {@code .CRS} and {@code .SRID} answered null on a {@code point()} result and on a stored point alike, while a
 * plain map keeps case-sensitive keys.
 */
class CypherPointFieldNamesCaseIssue15385Test extends TestHelper {

  private static final String[][] POINTS = {
      { "{x: 1, y: 2}", "x", "y", "crs", "srid" },
      { "{x: 1, y: 2, z: 3}", "x", "y", "z", "crs", "srid" },
      { "{longitude: 2.0, latitude: 1.0}", "x", "y", "longitude", "latitude", "crs", "srid" },
      { "{longitude: 2.0, latitude: 1.0, height: 3.0}", "x", "y", "z", "longitude", "latitude", "height", "crs", "srid" },
  };

  @Test
  void everyFieldAnswersInAnyLetterCaseOnAPointResult() {
    for (final String[] point : POINTS)
      for (int i = 1; i < point.length; i++) {
        final String field = point[i];
        final Object expected = value("point(" + point[0] + ")." + field);
        assertThat(expected).as(point[0] + "." + field).isNotNull();
        for (final String spelling : spellings(field))
          assertThat(value("point(" + point[0] + ")." + spelling)).as(point[0] + "." + spelling).isEqualTo(expected);
      }
  }

  @Test
  void everyFieldAnswersInAnyLetterCaseOnAStoredPoint() {
    database.transaction(() -> {
      for (final String[] point : POINTS)
        database.command("opencypher", "CREATE (:Place {loc: point(" + point[0] + ")})").close();
    });
    for (final String[] point : POINTS)
      for (int i = 1; i < point.length; i++) {
        final String field = point[i];
        final String where = "MATCH (p:Place) WHERE p.loc.crs = point(" + point[0] + ").crs AND p.loc.x = point(" + point[0] + ").x ";
        final Object expected = value("point(" + point[0] + ")." + field);
        for (final String spelling : spellings(field))
          try (final ResultSet result = database.query("opencypher", where + "RETURN p.loc." + spelling + " AS v")) {
            assertThat(result.next().<Object>getProperty("v")).as(point[0] + "." + spelling).isEqualTo(expected);
          }
      }
  }

  @Test
  void aWhereOnAnUpperCaseFieldMatches() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Place {loc: point({x: 1, y: 2})})").close());
    try (final ResultSet result = database.query("opencypher", "MATCH (p:Place) WHERE p.loc.X = 1.0 RETURN count(p) AS c")) {
      assertThat(result.next().<Object>getProperty("c")).isEqualTo(1L);
    }
  }

  @Test
  void aVariableBoundPointAnswersInAnyLetterCase() {
    try (final ResultSet result = database.query("opencypher",
        "WITH point({x: 1, y: 2}) AS p RETURN p.X AS x, p.CRS AS crs, p.Srid AS srid")) {
      final Result row = result.next();
      assertThat(row.<Object>getProperty("x")).isEqualTo(1.0);
      assertThat(row.<Object>getProperty("crs")).isEqualTo("cartesian");
      assertThat(row.<Object>getProperty("srid")).isEqualTo(7203);
    }
  }

  @Test
  void aMapProjectionAndASubscriptAnswerInAnyLetterCaseOnAPoint() {
    try (final ResultSet result = database.query("opencypher",
        "WITH point({x: 1, y: 2}) AS p RETURN p{.X, .Crs} AS projected, p['Y'] AS y, p['SRID'] AS srid, {x: 1}['X'] AS plain")) {
      final Result row = result.next();
      final Map<String, Object> projected = row.getProperty("projected");
      assertThat(projected.get("X")).isEqualTo(1.0);
      assertThat(projected.get("Crs")).isEqualTo("cartesian");
      assertThat(row.<Object>getProperty("y")).isEqualTo(2.0);
      assertThat(row.<Object>getProperty("srid")).isEqualTo(7203);
      assertThat(row.<Object>getProperty("plain")).isNull();
    }
  }

  @Test
  void aPlainMapKeepsCaseSensitiveKeys() {
    assertThat(value("{x: 1, y: 2}.X")).isNull();
    assertThat(value("{x: 1, y: 2}.x")).isEqualTo(1L);
    try (final ResultSet result = database.query("opencypher", "WITH {x: 1, y: 2} AS m RETURN m.X AS upper, m.x AS lower")) {
      final Result row = result.next();
      assertThat(row.<Object>getProperty("upper")).isNull();
      assertThat(row.<Object>getProperty("lower")).isEqualTo(1L);
    }
  }

  /**
   * The ceiling of the heuristic: a plain map with the shape of a point (a non-null crs and numeric coordinates) cannot be told from
   * one, and answers its point fields in any letter case. A map without the shape keeps case-sensitive keys.
   */
  @Test
  void aPlainMapShapedLikeAPointAnswersItsPointFieldsInAnyLetterCase() {
    assertThat(value("{x: 1, y: 2, crs: 'cartesian'}.X")).isEqualTo(1L);
    assertThat(value("{x: 1, y: 2, crs: 'cartesian'}['Y']")).isEqualTo(2L);
    // a key that names no point field keeps its case, shape or not
    assertThat(value("{x: 1, y: 2, crs: 'cartesian', name: 'a'}.NAME")).isNull();
    // no crs, no point shape
    assertThat(value("{x: 1, y: 2, crs: null}.X")).isNull();
  }

  @Test
  void anExactKeyWithANullValueIsNotReplacedByTheLowerCaseKey() {
    assertThat(value("{x: 1, y: 2, crs: 'cartesian', X: null}.X")).isNull();
  }

  private static String[] spellings(final String field) {
    return new String[] { field.toUpperCase(Locale.ROOT), Character.toUpperCase(field.charAt(0)) + field.substring(1) };
  }

  private Object value(final String expression) {
    try (final ResultSet result = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return result.next().getProperty("v");
    }
  }
}
