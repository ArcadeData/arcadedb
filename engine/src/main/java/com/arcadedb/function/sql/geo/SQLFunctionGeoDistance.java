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

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.Type;
import org.locationtech.spatial4j.shape.Point;
import org.locationtech.spatial4j.shape.Shape;

import java.util.Locale;

/**
 * SQL function geo.distance: computes the Haversine distance between two points.
 * Points may be WKT strings or Spatial4j Shape/Point objects.
 *
 * <p>Usage: {@code geo.distance(<point1>, <point2>[, <unit>])}</p>
 * <p>Unit: "m" (default), "km", "mi", "nmi"</p>
 * <p>Legacy usage, kept for the SQL {@code distance()} function: {@code distance(<lat1>, <lon1>, <lat2>, <lon2>[, <unit>])},
 * four numbers in degrees, answered in kilometers unless a unit is named</p>
 * <p>Returns: Double distance value</p>
 */
public class SQLFunctionGeoDistance extends SQLFunctionAbstract {
  public static final String NAME = "geo.distance";

  public SQLFunctionGeoDistance() {
    super(NAME);
  }

  /**
   * Two points and an optional unit. The optional third argument is the whole point of declaring this: Cypher's
   * {@code distance()} reaches here through {@code SQLFunctionBridge} and had been registered with the parser as
   * taking exactly two, which rejected every call that named a unit once the declaration became a gate (#5484).
   * <p>
   * Up to five for the SQL four-coordinate form {@code distance(<lat1>, <lon1>, <lat2>, <lon2>[, <unit>])} (#14260). The
   * function cannot tell which of its names invoked it, so {@code geo.distance} accepts that form too. Cypher's parser
   * keeps {@code distance()} at two or three arguments: in Cypher it takes points only.
   */
  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 5;
  }

  @Override
  public Object execute(final Object iThis, final Identifiable iCurrentRecord, final Object iCurrentResult,
      final Object[] iParams, final CommandContext iContext) {
    if (iParams == null || iParams.length < 2 || iParams[0] == null || iParams[1] == null)
      return null;

    if (iParams.length >= 4)
      return legacyDistance(iParams, iContext != null ? iContext.getDatabase() : null);

    final Shape shape1 = toShape(iParams[0]);
    final Shape shape2 = toShape(iParams[1]);
    // an EMPTY geometry has no position, so no distance to anything: NULL, as PostGIS's ST_Distance answers, rather than
    // the NaN of the haversine formula on its NaN coordinates (issue #12277)
    if (shape1.isEmpty() || shape2.isEmpty())
      return null;

    final String unit = iParams.length >= 3 && iParams[2] != null ? iParams[2].toString() : "m";

    final double distance;
    if (shape1 instanceof Point p1 && shape2 instanceof Point p2)
      distance = GeoUtils.haversineRadians(p1.getX(), p1.getY(), p2.getX(), p2.getY()) * GeoUtils.EARTH_RADIUS_KM;
    else
      // between the closest points of the shapes, 0 when they intersect, rather than between the centres of their
      // bounding boxes (issue #10210)
      distance = Math.toRadians(GeoUtils.distanceDegrees(shape1, shape2)) * GeoUtils.EARTH_RADIUS_KM;

    return inUnit(distance, unit);
  }

  /**
   * The form {@code distance(<lat1>, <lon1>, <lat2>, <lon2>[, <unit>])} the SQL function documents, as
   * {@code WHERE distance(x, y, 52.20472, 0.14056) <= 30}: the coordinates are numbers of degrees (the first of each pair is the
   * latitude) and the answer is in kilometers unless the fifth argument names a unit. It was a form of the {@code distance()}
   * function until the geo.* functions replaced it (#3510), which left the statements written for it failing on the argument count.
   */
  private static Object legacyDistance(final Object[] params, final Database database) {
    if (params[2] == null || params[3] == null)
      return null;
    final double lat1 = degrees(params[0], database);
    final double lon1 = degrees(params[1], database);
    final double lat2 = degrees(params[2], database);
    final double lon2 = degrees(params[3], database);
    final double kilometers = GeoUtils.haversineRadians(lon1, lat1, lon2, lat2) * GeoUtils.EARTH_RADIUS_KM;
    return inUnit(kilometers, params.length > 4 && params[4] != null ? params[4].toString() : "km");
  }

  /**
   * A coordinate of the four-number form as a double. Any value the DOUBLE type converts is accepted, as the removed
   * {@code SQLFunctionDistance} did, so a coordinate stored as a numeric STRING keeps working.
   */
  private static double degrees(final Object param, final Database database) {
    if (param instanceof Number number)
      return number.doubleValue();
    Object converted;
    try {
      converted = Type.convert(database, param, Double.class);
    } catch (final RuntimeException e) {
      converted = null;
    }
    if (!(converted instanceof Number number))
      throw new IllegalArgumentException("distance() expects numbers of degrees as its coordinates, but received '" + param + "'");
    return number.doubleValue();
  }

  /**
   * A distance in kilometers converted to the unit named ("m", "km", "mi" or "nmi", in any case). Cypher's {@code distance()}
   * converts the meters of two geographic points with it too, so both languages accept and refuse the same units.
   */
  public static double inUnit(final double kilometers, final String unit) {
    return switch (unit.toLowerCase(Locale.ROOT)) {
      case "km" -> kilometers;
      case "m" -> kilometers * 1000;
      case "mi" -> kilometers * 0.621371192;
      case "nmi" -> kilometers * 0.539956803;
      default ->
          throw new IllegalArgumentException("Unsupported unit '" + unit + "'. Use m (default), km, mi, nmi.");
    };
  }

  /**
   * The shape of an argument: a Shape, a WKT string or a Cypher point map.
   */
  private static Shape toShape(final Object param) {
    final Shape shape = GeoUtils.parseGeometry(param);
    if (shape == null)
      throw new IllegalArgumentException("Cannot parse geometry from: " + param);
    return shape;
  }

  @Override
  public String getAlias() {
    return "distance";
  }

  @Override
  public String getSyntax() {
    return "geo.distance(<point1>, <point2>[, <unit>]) or distance(<lat1>, <lon1>, <lat2>, <lon2>[, <unit>])";
  }
}
