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

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.List;

/**
 * SQL function geo.polygon: constructs a WKT POLYGON string from a list of coordinate pairs.
 * The ring is automatically closed if the first and last points differ.
 *
 * <p>Usage: {@code geo.polygon([[x1,y1],[x2,y2],...])}</p>
 * <p>Returns: WKT string {@code "POLYGON ((x1 y1, x2 y2, ..., x1 y1))"}</p>
 */
public class SQLFunctionGeoPolygon extends SQLFunctionAbstract {
  public static final String NAME = "geo.polygon";

  public SQLFunctionGeoPolygon() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object iThis, final Identifiable iCurrentRecord, final Object iCurrentResult,
      final Object[] iParams, final CommandContext iContext) {
    if (iParams == null || iParams.length < 1 || iParams[0] == null)
      return null;

    // issue #11589: a value that is no list of points is the caller's mistake, not a ClassCastException
    if (!(iParams[0] instanceof List<?> points))
      throw new TypeMismatchException(getName() + "() expects a list of points, got " + iParams[0].getClass().getSimpleName());
    if (points.isEmpty())
      return null;

    final StringBuilder sb = new StringBuilder("POLYGON ((");
    for (int i = 0; i < points.size(); i++) {
      if (i > 0)
        sb.append(", ");
      appendCoord(sb, points.get(i));
    }

    // Close the ring if not already closed
    final Object first = points.get(0);
    final Object last = points.get(points.size() - 1);
    if (!coordsEqual(first, last)) {
      sb.append(", ");
      appendCoord(sb, first);
    }

    sb.append("))");
    return sb.toString();
  }

  private void appendCoord(final StringBuilder sb, final Object point) {
    final double[] xy = GeoUtils.pointXY(point);
    sb.append(GeoUtils.formatCoord(xy[0])).append(" ").append(GeoUtils.formatCoord(xy[1]));
  }

  private boolean coordsEqual(final Object a, final Object b) {
    final double[] ca = GeoUtils.pointXY(a);
    final double[] cb = GeoUtils.pointXY(b);
    return Double.compare(ca[0], cb[0]) == 0 && Double.compare(ca[1], cb[1]) == 0;
  }

  @Override
  public String getAlias() {
    return "polygon";
  }

  @Override
  public String getSyntax() {
    return "geo.polygon([[x1,y1],[x2,y2],...] | [point1, point2, ...])";
  }
}
