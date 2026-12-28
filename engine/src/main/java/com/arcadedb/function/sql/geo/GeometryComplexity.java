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

import org.locationtech.jts.algorithm.LineIntersector;
import org.locationtech.jts.algorithm.RobustLineIntersector;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateArrays;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.Polygonal;
import org.locationtech.jts.noding.BasicSegmentString;
import org.locationtech.jts.noding.MCIndexNoder;
import org.locationtech.jts.noding.MCIndexSegmentSetMutualIntersector;
import org.locationtech.jts.noding.SegmentIntersector;
import org.locationtech.jts.noding.SegmentString;
import org.locationtech.jts.noding.SegmentStringUtil;
import org.locationtech.spatial4j.shape.Shape;
import org.locationtech.spatial4j.shape.ShapeCollection;
import org.locationtech.spatial4j.shape.jts.JtsGeometry;

import java.util.ArrayList;
import java.util.List;

/**
 * Bounds the number of points where the segments of the geometries given to JTS meet. JTS keeps a node of its topology
 * graph, outside the heap accounting and the timeout of the query, for every point inside a segment where another segment
 * of the same geometry meets it, and for every vertex of one operand inside a segment of the other. Their number can grow
 * with the square of the number of vertices, so it is counted first, in the memory of the segments alone, and the count
 * stops at the limit: {@link #MIN_LIMIT}, or {@link #LIMIT_PER_VERTEX} for each vertex when that is more.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GeometryComplexity {
  static final int MIN_LIMIT        = 100_000;
  static final int LIMIT_PER_VERTEX = 10;

  private GeometryComplexity() {
  }

  /**
   * Checks the segments of a shape read from text. A single polygonal geometry has been validated while it was read, so
   * its rings do not cross and it is not counted again.
   */
  static void check(final Shape shape) {
    if (shape instanceof JtsGeometry jtsShape) {
      if (!(jtsShape.getGeom() instanceof Polygonal))
        check(jtsShape.getGeom());
    } else if (shape instanceof ShapeCollection<?>) {
      final List<Geometry> geometries = new ArrayList<>();
      collect(shape, geometries);
      check(geometries);
    }
  }

  /** Checks a geometry that has not been validated: every line and ring of it, of all its members together. */
  static void check(final Geometry geometry) {
    final int vertices = geometry.getNumPoints();
    final long limit = limit(vertices);
    if (pairs(vertices) <= limit)
      return;
    checkSegments(segmentStrings(geometry), limit);
  }

  private static void check(final List<Geometry> geometries) {
    int vertices = 0;
    for (final Geometry geometry : geometries)
      vertices += geometry.getNumPoints();
    final long limit = limit(vertices);
    if (pairs(vertices) <= limit)
      return;

    final List<SegmentString> segments = new ArrayList<>();
    for (final Geometry geometry : geometries)
      segments.addAll(segmentStrings(geometry));
    checkSegments(segments, limit);
  }

  /** Checks the two operands of a relation, each of which has already passed the check on its own. */
  static void checkPair(final Shape a, final Shape b) {
    // a point, a rectangle or a circle meets a geometry a number of times that grows with its vertices only
    if (!mayHoldSegments(a) || !mayHoldSegments(b))
      return;
    if (a instanceof JtsGeometry jtsA && b instanceof JtsGeometry jtsB) {
      checkPair(jtsA.getGeom(), jtsB.getGeom());
      return;
    }
    // the members of a collection are counted together, in one search rather than one for each pair of members
    checkPair(asGeometry(a), asGeometry(b));
  }

  private static Geometry asGeometry(final Shape shape) {
    final List<Geometry> geometries = new ArrayList<>();
    collect(shape, geometries);
    return GeoUtils.SPATIAL_CONTEXT.getGeometryFactory().createGeometryCollection(geometries.toArray(new Geometry[0]));
  }

  /** Counts the vertices of the one geometry that lie inside a segment of the other. Plain crossings are not kept by JTS. */
  static void checkPair(final Geometry a, final Geometry b) {
    final int verticesA = a.getNumPoints();
    final int verticesB = b.getNumPoints();
    final long limit = limit((long) verticesA + verticesB);
    // geometries that are apart are answered without a topology graph
    if ((long) verticesA * verticesB <= limit || !a.getEnvelopeInternal().intersects(b.getEnvelopeInternal()))
      return;

    final Counter counter = new Counter(limit, false);
    new MCIndexSegmentSetMutualIntersector(segmentStrings(a)).process(segmentStrings(b), counter);
    if (counter.isDone())
      throw new GeometryTooComplexException(
          "Geometries too complex to compare: the vertices of one lie inside the segments of the other more than " + limit
              + " times");
  }

  private static void checkSegments(final List<SegmentString> segments, final long limit) {
    final Counter counter = new Counter(limit, true);
    new MCIndexNoder(counter).computeNodes(segments);
    if (counter.isDone())
      throw new GeometryTooComplexException("Geometry too complex: its segments intersect each other more than " + limit + " times");
  }

  /**
   * The lines and rings of a geometry, a point repeated in a row taken once: it adds no node, and the search below would
   * otherwise compare every one of its empty segments with all the others.
   */
  private static List<SegmentString> segmentStrings(final Geometry geometry) {
    final List<?> extracted = SegmentStringUtil.extractBasicSegmentStrings(geometry);
    final List<SegmentString> segments = new ArrayList<>(extracted.size());
    for (final Object item : extracted) {
      final Coordinate[] coordinates = CoordinateArrays.removeRepeatedPoints(((SegmentString) item).getCoordinates());
      if (coordinates.length > 1)
        segments.add(new BasicSegmentString(coordinates, null));
    }
    return segments;
  }

  private static boolean mayHoldSegments(final Shape shape) {
    return shape instanceof JtsGeometry || shape instanceof ShapeCollection<?>;
  }

  private static void collect(final Shape shape, final List<Geometry> geometries) {
    if (shape instanceof JtsGeometry jtsShape)
      geometries.add(jtsShape.getGeom());
    else if (shape instanceof ShapeCollection<?> collection)
      for (final Shape member : collection)
        collect(member, geometries);
  }

  private static long limit(final long vertices) {
    return Math.max(MIN_LIMIT, LIMIT_PER_VERTEX * vertices);
  }

  private static long pairs(final long vertices) {
    return vertices * (vertices - 1) / 2;
  }

  /**
   * Counts the pairs of segments that meet at a point inside at least one of them, keeping nothing, up to the limit. A
   * vertex two segments share adds no node to either, so consecutive segments, repeated points and a path that runs again
   * over the same vertices are free.
   */
  private static final class Counter implements SegmentIntersector {
    private final LineIntersector intersector = new RobustLineIntersector();
    private final long            limit;
    // within one geometry a point inside both segments is a node; between two geometries it is not kept
    private final boolean         countCrossings;
    private       long            count;

    private Counter(final long limit, final boolean countCrossings) {
      this.limit = limit;
      this.countCrossings = countCrossings;
    }

    @Override
    public void processIntersections(final SegmentString first, final int firstIndex, final SegmentString second,
        final int secondIndex) {
      if (count > limit || (first == second && firstIndex == secondIndex))
        return;
      intersector.computeIntersection(first.getCoordinate(firstIndex), first.getCoordinate(firstIndex + 1),
          second.getCoordinate(secondIndex), second.getCoordinate(secondIndex + 1));
      if (intersector.hasIntersection() && intersector.isInteriorIntersection() && (countCrossings || !intersector.isProper()))
        ++count;
    }

    @Override
    public boolean isDone() {
      return count > limit;
    }
  }
}
