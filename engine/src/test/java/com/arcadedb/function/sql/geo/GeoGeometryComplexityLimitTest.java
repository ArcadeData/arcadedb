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
import com.arcadedb.database.RID;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.index.geospatial.LSMTreeGeoIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The geo functions and the GEOSPATIAL index refuse geometries whose segments meet more often than the limit, and keep
 * taking long lines and large polygons that stay within it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GeoGeometryComplexityLimitTest extends TestHelper {
  private static final String DIAGONAL = "LINESTRING (0 0, 90 80)";
  private static final String TOO_COMPLEX = "too complex";

  /** From one meridian to the other and back: with ascending latitudes no two segments meet, shuffled about half do. */
  private static String line(final int points, final boolean dense, final int west) {
    final List<Integer> order = new ArrayList<>(points);
    for (int i = 0; i < points; i++)
      order.add(i);
    if (dense)
      Collections.shuffle(order, new Random(42));
    final StringBuilder wkt = new StringBuilder("LINESTRING (");
    for (int i = 0; i < points; i++)
      wkt.append(i == 0 ? "" : ", ").append(west + i % 2 * 90).append(' ')
          .append(GeoUtils.formatCoord(order.get(i) * 80.0 / points));
    return wkt.append(")").toString();
  }

  private static String multiLine(final int lines) {
    final StringBuilder wkt = new StringBuilder("MULTILINESTRING (");
    for (int i = 0; i < lines; i++) {
      final String at = GeoUtils.formatCoord(i * 80.0 / lines + 0.01);
      wkt.append(i == 0 ? "" : ", ").append("(0 ").append(at).append(", 80 ").append(at).append("), (").append(at)
          .append(" 0, ").append(at).append(" 80)");
    }
    return wkt.append(")").toString();
  }

  /** A straight line along the equator with many vertices. */
  private static String straight(final int points) {
    final StringBuilder wkt = new StringBuilder("LINESTRING (");
    for (int i = 0; i < points; i++)
      wkt.append(i == 0 ? "" : ", ").append(GeoUtils.formatCoord(1 + i * 80.0 / points)).append(" 0");
    return wkt.append(")").toString();
  }

  /** A line that goes to and fro over the same stretch of the equator. */
  private static String toAndFro(final int points) {
    final StringBuilder wkt = new StringBuilder("LINESTRING (");
    for (int i = 0; i < points; i++)
      wkt.append(i == 0 ? "" : ", ").append(i % 2 * 90).append(" 0");
    return wkt.append(")").toString();
  }

  private static String circle(final int points) {
    final StringBuilder wkt = new StringBuilder("POLYGON ((");
    for (int i = 0; i < points; i++) {
      final double angle = 2 * Math.PI * i / points;
      wkt.append(GeoUtils.formatCoord(40 * Math.cos(angle))).append(' ').append(GeoUtils.formatCoord(40 * Math.sin(angle)))
          .append(", ");
    }
    return wkt.append("40 0))").toString();
  }

  private static void isClientError(final Throwable error) {
    assertThat(ErrorCategory.of(error)).isEqualTo(ErrorCategory.VALIDATION);
  }

  private Object evaluate(final String expression, final Object... params) {
    try (final ResultSet result = database.query("sql", "select " + expression + " as v", params)) {
      return result.next().getProperty("v");
    }
  }

  private void assertRefused(final String expression, final Object... params) {
    assertThatThrownBy(() -> evaluate(expression, params)).as(expression).hasStackTraceContaining(TOO_COMPLEX)
        .satisfies(GeoGeometryComplexityLimitTest::isClientError);
  }

  @Test
  void functionsRefuseALineOverTheLimit() {
    final String dense = line(900, true, 0);
    for (final String function : new String[] { "intersects", "disjoint", "within", "contains", "crosses", "touches", "overlaps",
        "equals", "distance" }) {
      assertRefused("geo." + function + "(?, ?)", dense, DIAGONAL);
      assertRefused("geo." + function + "(?, ?)", DIAGONAL, dense);
    }
    assertRefused("geo.dWithin(?, ?, 1.0)", dense, DIAGONAL);
    assertRefused("geo.buffer(?, 0.1)", dense);
  }

  @Test
  void bufferTextAndCollectionsAreCheckedToo() {
    final String dense = line(900, true, 0);
    assertRefused("geo.intersects(?, 'POINT (1 1)')", "BUFFER(" + dense + ", 0.01)");
    assertRefused("geo.buffer(?, 0.1)", "BUFFER(" + dense + ", 0.01)");
    assertRefused("geo.intersects(?, 'POINT (1 1)')", "GEOMETRYCOLLECTION (POINT (1 1), " + dense + ")");
    assertRefused("geo.intersects(?, 'POINT (1 1)')", "GEOMETRYCOLLECTION (BUFFER(" + dense + ", 0.01))");
    // longitudes past 180: the line is cut at the antimeridian
    assertRefused("geo.intersects(?, 'POINT (101 1)')", line(900, true, 100));
    // short lines that all meet each other count together
    assertRefused("geo.intersects(?, 'POINT (1 1)')", multiLine(350));
  }

  @Test
  void comparingTwoGeometriesOverTheLimitIsRefused() {
    // the second line meets itself only at its ends, and every one of its segments runs over all the vertices of the first
    final String straight = straight(600);
    final String toAndFro = toAndFro(600);
    for (final String function : new String[] { "intersects", "disjoint", "within", "contains", "crosses", "touches", "overlaps",
        "distance" }) {
      assertRefused("geo." + function + "(?, ?)", straight, toAndFro);
      assertRefused("geo." + function + "(?, ?)", toAndFro, straight);
    }
    assertRefused("geo.intersects(?, ?)", "GEOMETRYCOLLECTION (POINT (1 1), " + straight + ")", toAndFro);
    assertThat(evaluate("geo.intersects(?, ?)", straight, toAndFro(4))).isEqualTo(true);
  }

  @Test
  void methodsAndIndexRefuseALineOverTheLimit() {
    database.transaction(() -> {
      database.command("sql", "create document type Track");
      database.command("sql", "create property Track.coords string");
      database.command("sql", "create index on Track (coords) geospatial");
      database.command("sql", "insert into Track set coords = ?", straight(600));
    });
    final String dense = line(900, true, 0);

    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "insert into Track set coords = ?", dense)))
        .hasStackTraceContaining(TOO_COMPLEX).satisfies(GeoGeometryComplexityLimitTest::isClientError);
    for (final String where : new String[] { "geo.intersects(coords, ?) = true", "coords.intersectsWith(?) = true",
        "coords.isWithin(?) = true" }) {
      assertThatThrownBy(() -> {
        try (final ResultSet result = database.query("sql", "select from Track where " + where, dense)) {
          result.stream().count();
        }
      }).as(where).hasStackTraceContaining(TOO_COMPLEX).satisfies(GeoGeometryComplexityLimitTest::isClientError);
    }
    assertThatThrownBy(() -> {
      try (final ResultSet result = database.query("sql", "select from Track where coords.intersectsWith(?) = true",
          toAndFro(600))) {
        result.stream().count();
      }
    }).hasStackTraceContaining(TOO_COMPLEX).satisfies(GeoGeometryComplexityLimitTest::isClientError);

    try (final ResultSet result = database.query("sql", "select count() as c from Track")) {
      assertThat(result.next().<Long>getProperty("c")).isEqualTo(1L);
    }
    try (final ResultSet result = database.query("sql", "select from Track where geo.intersects(coords, ?) = true",
        toAndFro(4))) {
      assertThat(result.stream().count()).isEqualTo(1L);
    }
  }

  @Test
  void storedValuesOverTheLimitAreReportedAndCanBeDeleted() {
    final String dense = line(900, true, 0);
    database.transaction(() -> {
      database.command("sql", "create document type Track");
      database.command("sql", "create property Track.coords string");
      database.command("sql", "insert into Track set coords = ?", dense);
    });
    // the build skips the record
    database.command("sql", "create index on Track (coords) geospatial");

    assertThatThrownBy(() -> {
      try (final ResultSet result = database.query("sql",
          "select from Track where coords.intersectsWith('POINT (1 1)') = true")) {
        result.stream().count();
      }
    }).hasStackTraceContaining(TOO_COMPLEX).satisfies(GeoGeometryComplexityLimitTest::isClientError);

    final LSMTreeGeoIndex index = (LSMTreeGeoIndex) database.getSchema().getType("Track").getAllIndexes(false).iterator().next()
        .getIndexesOnBuckets()[0];
    assertThatThrownBy(() -> index.get(new Object[] { dense })).isInstanceOf(GeometryTooComplexException.class);

    // entries as an index written before the limit holds them
    database.transaction(() -> {
      final RID rid = database.iterateType("Track", false).next().getIdentity();
      index.putReplay(new Object[] { "s0" }, new RID[] { rid });
      index.putReplay(new Object[] { "s1" }, new RID[] { rid });
    });
    // a second record sharing a cell, whose entry stays
    database.transaction(() -> {
      database.command("sql", "insert into Track set coords = 'POINT (1 1)'");
    });
    final long ofBoth = index.countEntries();
    assertThat(ofBoth).isGreaterThan(2);
    database.transaction(() -> {
      final RID other = database.query("sql", "select @rid as r from Track where coords = 'POINT (1 1)'").next().getProperty("r");
      index.putReplay(new Object[] { "s0" }, new RID[] { other });
    });

    database.transaction(() -> database.command("sql", "delete from Track where coords <> 'POINT (1 1)'"));
    assertThat(index.countEntries()).isEqualTo(ofBoth - 1);
  }

  @Test
  void removingAnItemOverTheLimitKeepsTheEntriesOfTheOtherItems() {
    database.transaction(() -> {
      database.command("sql", "create document type Route");
      database.command("sql", "create property Route.stops list of string");
      database.command("sql", "insert into Route set stops = ?", List.of(line(900, true, 0), "POINT (1 1)"));
    });
    database.command("sql", "create index on Route (stops by item) geospatial");
    final LSMTreeGeoIndex index = (LSMTreeGeoIndex) database.getSchema().getType("Route").getAllIndexes(false).iterator().next()
        .getIndexesOnBuckets()[0];
    final long ofThePoint = index.countEntries();
    assertThat(ofThePoint).isPositive();

    database.transaction(() -> database.command("sql", "update Route set stops = ['POINT (1 1)']"));
    assertThat(index.countEntries()).isEqualTo(ofThePoint);
  }

  @Test
  void removingAMapValueOverTheLimitKeepsTheEntriesOfTheOtherValues() {
    database.transaction(() -> {
      database.command("sql", "create document type Area");
      database.command("sql", "create property Area.marks map of string");
      database.command("sql", "insert into Area set marks = ?", (Object) Map.of("a", line(900, true, 0), "b", "POINT (1 1)"));
    });
    database.command("sql", "create index on Area (marks by value) geospatial");
    final LSMTreeGeoIndex index = (LSMTreeGeoIndex) database.getSchema().getType("Area").getAllIndexes(false).iterator().next()
        .getIndexesOnBuckets()[0];
    final long ofThePoint = index.countEntries();
    assertThat(ofThePoint).isPositive();

    database.transaction(() -> database.command("sql", "update Area set marks = ?", (Object) Map.of("b", "POINT (1 1)")));
    assertThat(index.countEntries()).isEqualTo(ofThePoint);
  }

  @Test
  void longLinesAndLargePolygonsAreEvaluated() {
    assertThat(evaluate("geo.crosses(?, ?)", line(5_000, false, 0), DIAGONAL)).isEqualTo(true);
    assertThat(evaluate("geo.crosses(?, ?)", line(200, true, 0), DIAGONAL)).isEqualTo(true);
    assertThat(evaluate("geo.intersects(?, ?)", "BUFFER(" + line(5_000, false, 0) + ", 0.001)", "POINT (0 0)")).isEqualTo(true);
    assertThat(evaluate("geo.intersects(?, 'POINT (1 1)')", circle(20_000))).isEqualTo(true);
    assertThat(evaluate("geo.contains(?, ?)", circle(20_000), circle(5_000))).isNotNull();
    assertThat(evaluate("geo.intersects(?, 'POINT (1 1)')", multiLine(50))).isNotNull();
  }

  @Test
  void verticesVisitedAgainDoNotCount() {
    // the same stretch over and over, and a receiver that stands still: the segments only meet at their vertices
    assertThat(evaluate("geo.intersects(?, 'POINT (0 0)')", toAndFro(2_000))).isEqualTo(true);
    final StringBuilder still = new StringBuilder("LINESTRING (0 0");
    for (int i = 0; i < 2_000; i++)
      still.append(", 10 10");
    assertThat(evaluate("geo.intersects(?, 'POINT (10 10)')", still.append(", 20 20)").toString())).isEqualTo(true);
    // standing still on a stretch passed by
    final StringBuilder onTheWay = new StringBuilder("LINESTRING (0 0, 20 20");
    for (int i = 0; i < 2_000; i++)
      onTheWay.append(", 10 10");
    assertThat(evaluate("geo.intersects(?, 'POINT (10 10)')", onTheWay.append(")").toString())).isEqualTo(true);
  }
}
