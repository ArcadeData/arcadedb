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
package com.arcadedb.function.geo;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.Map;

/**
 * point.withinBBox(point, lowerLeft, upperRight) - checks if a point is within a bounding box.
 * All 3 arguments are maps with x/y or longitude/latitude; any other value gives {@code null}, as in Neo4j (issue #13988).
 * When they carry a third coordinate (z or height) it is checked against the box too; a 2D point against a 3D box, or the
 * reverse, gives {@code null} (issue #12273).
 */
public class PointWithinBBoxFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "point.withinBBox";
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    // A value that is not a point (null, a number, a string, a list, a record) has no answer: null, as in Neo4j (issue #13988)
    if (!(args[0] instanceof Map<?, ?> pointMap) || !(args[1] instanceof Map<?, ?> lowerLeftMap)
        || !(args[2] instanceof Map<?, ?> upperRightMap))
      return null;
    final boolean pointGeo = CypherPointDistanceFunction.isGeographic(pointMap);
    final boolean lowerLeftGeo = CypherPointDistanceFunction.isGeographic(lowerLeftMap);
    final boolean upperRightGeo = CypherPointDistanceFunction.isGeographic(upperRightMap);
    if (pointGeo != lowerLeftGeo || lowerLeftGeo != upperRightGeo)
      return null;
    // A map with no x/y nor longitude/latitude is no point either, as point.distance() reads it
    final double[] point = extractCoordinates(pointMap, pointGeo);
    if (point == null)
      return null;
    final double[] lowerLeft = extractCoordinates(lowerLeftMap, lowerLeftGeo);
    if (lowerLeft == null)
      return null;
    final double[] upperRight = extractCoordinates(upperRightMap, upperRightGeo);
    if (upperRight == null)
      return null;
    // A 2D point against a 3D box (or the reverse) has no answer, as in Neo4j (issue #12273)
    final Number pointZ = CypherPointDistanceFunction.thirdCoordinate(pointMap, lowerLeftGeo);
    final Number lowerLeftZ = CypherPointDistanceFunction.thirdCoordinate(lowerLeftMap, lowerLeftGeo);
    final Number upperRightZ = CypherPointDistanceFunction.thirdCoordinate(upperRightMap, lowerLeftGeo);
    if (pointZ != null && lowerLeftZ != null && upperRightZ != null) {
      if (pointZ.doubleValue() < lowerLeftZ.doubleValue() || pointZ.doubleValue() > upperRightZ.doubleValue())
        return false;
    } else if (pointZ != null || lowerLeftZ != null || upperRightZ != null)
      return null;
    final boolean longitudeInRange;
    if (lowerLeftGeo && lowerLeft[0] > upperRight[0])
      // Crossmeridian bbox: lowerLeft.longitude > upperRight.longitude means the box wraps around ±180
      longitudeInRange = point[0] >= lowerLeft[0] || point[0] <= upperRight[0];
    else
      longitudeInRange = lowerLeft[0] <= point[0] && point[0] <= upperRight[0];
    return longitudeInRange && lowerLeft[1] <= point[1] && point[1] <= upperRight[1];
  }

  /**
   * The two coordinates of a point, or {@code null} when the map has neither pair. A geographic point reads
   * longitude/latitude first, any other x/y first; each falls back to the other pair, so a map that names its crs but carries
   * only one of the two pairs still answers.
   */
  private static double[] extractCoordinates(final Map<?, ?> map, final boolean geographic) {
    final double[] coordinates = geographic ? pair(map, "longitude", "latitude") : pair(map, "x", "y");
    if (coordinates != null)
      return coordinates;
    return geographic ? pair(map, "x", "y") : pair(map, "longitude", "latitude");
  }

  private static double[] pair(final Map<?, ?> map, final String first, final String second) {
    return map.get(first) instanceof Number a && map.get(second) instanceof Number b ?
        new double[] { a.doubleValue(), b.doubleValue() } :
        null;
  }
}
