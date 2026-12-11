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
import com.arcadedb.function.sql.geo.SQLFunctionGeoDistance;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.Map;

/**
 * Cypher {@code distance(point1, point2[, unit])}.
 * <p>
 * {@code distance()} is Neo4j's old name of {@code point.distance()}, so two point values get the answer
 * {@code point.distance()} gives (issue #12604): the Neo4j Earth radius and the height of a WGS-84 3D point, the Euclidean
 * distance of two Cartesian points, and {@code null} for points of different coordinate reference systems or dimensions. A
 * unit converts the meters of two geographic points. Every other form - WKT strings, shapes, a unit on Cartesian points - is
 * the ArcadeDB extension served by the SQL {@code geo.distance}, unchanged.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class CypherDistanceFunction implements StatelessFunction {
  private final StatelessFunction           geoDistance;
  private final CypherPointDistanceFunction pointDistance = new CypherPointDistanceFunction();

  /**
   * @param geoDistance the SQL {@code geo.distance} as Cypher reaches it, which serves every call that is not a pair of points
   */
  public CypherDistanceFunction(final StatelessFunction geoDistance) {
    this.geoDistance = geoDistance;
  }

  @Override
  public String getName() {
    return "distance";
  }

  /**
   * The bounds of the wrapped {@code geo.distance}: the parser keeps Cypher's {@code distance()} narrower (two points and an
   * optional unit), as before.
   */
  @Override
  public int getMinArgs() {
    return geoDistance.getMinArgs();
  }

  @Override
  public int getMaxArgs() {
    return geoDistance.getMaxArgs();
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args.length <= 3 && args[0] instanceof Map<?, ?> p1 && args[1] instanceof Map<?, ?> p2) {
      // no unit (or a null one, which has always meant the default): what point.distance() answers
      if (args.length == 2 || args[2] == null)
        return pointDistance.execute(args.length == 2 ? args : new Object[] { p1, p2 }, context);

      final boolean geographic = CypherPointDistanceFunction.isGeographic(p1);
      // points of different coordinate reference systems have no distance, whatever unit it is asked in
      if (geographic != CypherPointDistanceFunction.isGeographic(p2))
        return null;
      if (geographic) {
        final Object meters = pointDistance.execute(new Object[] { p1, p2 }, context);
        return meters == null ? null : SQLFunctionGeoDistance.inUnit(((Number) meters).doubleValue() / 1000D, args[2].toString());
      }
    }
    return geoDistance.execute(args, context);
  }
}
