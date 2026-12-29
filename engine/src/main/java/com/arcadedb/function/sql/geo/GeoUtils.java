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

import com.arcadedb.log.LogManager;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.AffineTransformation;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;
import org.locationtech.jts.io.WKTWriter;
import org.locationtech.jts.operation.distance.DistanceOp;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.locationtech.spatial4j.context.SpatialContext;
import org.locationtech.spatial4j.context.SpatialContextFactory;
import org.locationtech.spatial4j.context.jts.DatelineRule;
import org.locationtech.spatial4j.context.jts.JtsSpatialContext;
import org.locationtech.spatial4j.context.jts.JtsSpatialContextFactory;
import org.locationtech.spatial4j.io.ShapeIO;
import org.locationtech.spatial4j.shape.Circle;
import org.locationtech.spatial4j.shape.Point;
import org.locationtech.spatial4j.shape.Rectangle;
import org.locationtech.spatial4j.shape.Shape;
import org.locationtech.spatial4j.shape.ShapeCollection;
import org.locationtech.spatial4j.shape.SpatialRelation;
import org.locationtech.spatial4j.shape.jts.JtsGeometry;
import org.locationtech.spatial4j.shape.jts.JtsShapeFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.logging.Level;

/**
 * Geospatial utility class.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class GeoUtils {
  static final JtsSpatialContextFactory FACTORY         = newFactory();
  static final JtsSpatialContext        SPATIAL_CONTEXT = new JtsSpatialContext(FACTORY);
  /** Mean Earth radius of the haversine formula {@code geo.distance()} answers with, in kilometres. */
  public static final double EARTH_RADIUS_KM = 6371.0;

  // Spatial4j's readers are thread-safe. Declared after FACTORY and SPATIAL_CONTEXT, which it is built from
  private static final BoundedWKTReader SHAPE_READER = new BoundedWKTReader(SPATIAL_CONTEXT, FACTORY);

  // WKTReader/WKTWriter are not thread-safe; use ThreadLocal to avoid per-call allocation
  private static final ThreadLocal<WKTReader> WKT_READER = ThreadLocal.withInitial(WKTReader::new);
  private static final ThreadLocal<WKTWriter> WKT_WRITER = ThreadLocal.withInitial(WKTWriter::new);

  /**
   * Geodetic (lon/lat), with {@link DatelineRule#none}: a polygon means the area its coordinates enclose, read on the
   * longitude/latitude plane as OGC WKT, PostGIS {@code geometry}, Shapely and GeoJSON (RFC 7946) read it.
   * <p>
   * Spatial4j's default, {@link DatelineRule#width180}, assumed no polygon is wider than 180 degrees and read a wider
   * one as crossing the antimeridian: a band from -100 to 100 of longitude was taken for the 160 degrees around the
   * back of the globe, a polar cap from -180 to 180 collapsed to nothing, and a wide polygon that is not a rectangle
   * failed to parse at all (issue #10210). A shape crossing the antimeridian is written either as a MULTIPOLYGON split
   * at 180, or with longitudes past it ({@code 170 .. 190}), which {@link #parseGeometry} splits there.
   */
  private static JtsSpatialContextFactory newFactory() {
    final JtsSpatialContextFactory factory = new JtsSpatialContextFactory();
    factory.datelineRule = DatelineRule.none;
    return factory;
  }

  public static SpatialContextFactory getFactory() {
    return FACTORY;
  }

  public static SpatialContext getSpatialContext() {
    return SPATIAL_CONTEXT;
  }

  public static double getDoubleValue(final Object param) {
    if (!(param instanceof Number))
      throw new IllegalArgumentException("Expected a numeric value, got: " + (param == null ? "null" : param.getClass().getSimpleName()));
    return ((Number) param).doubleValue();
  }

  /**
   * Reads the x/y of one vertex given to a geometry constructor ({@code geo.lineString()}, {@code geo.polygon()}): a
   * Spatial4j point, an {@code [x, y]} pair, or whatever a {@code point()} call returns (the WKT string {@code POINT (x y)})
   * or a Cypher point map. An EMPTY point has no position, so it is no vertex: it is refused like any value that is not a
   * point rather than read as the NaN coordinates of a constructed geometry (issue #12277).
   *
   * @throws IllegalArgumentException if the value is not a point, or is an EMPTY one
   */
  public static double[] pointXY(final Object point) {
    if (point instanceof Point p && !p.isEmpty())
      return new double[] { p.getX(), p.getY() };
    if (point instanceof List<?> list) {
      if (list.size() < 2)
        throw new IllegalArgumentException("Invalid point element: " + point);
      try {
        return new double[] { getDoubleValue(list.get(0)), getDoubleValue(list.get(1)) };
      } catch (final ClassCastException | IllegalArgumentException e) {
        throw new IllegalArgumentException("Invalid point element: " + point, e);
      }
    }
    if (point instanceof String || point instanceof Map<?, ?>) {
      final Shape shape;
      try {
        shape = parseGeometry(point);
      } catch (final IllegalArgumentException e) {
        throw new IllegalArgumentException("Invalid point element: " + point, e);
      }
      if (shape instanceof Point p && !p.isEmpty())
        return new double[] { p.getX(), p.getY() };
    }
    throw new IllegalArgumentException("Invalid point element: " + point);
  }

  /**
   * Parse a value that can be either a Spatial4j Shape or a WKT string into a Shape.
   * Returns null if the value is null.
   */
  public static Shape parseGeometry(final Object value) {
    if (value == null)
      return null;
    if (value instanceof Shape shape)
      return shape;
    // Cypher point() returns a Map with x/y or longitude/latitude keys
    if (value instanceof Map<?, ?> map) {
      final double x;
      final double y;
      if (map.containsKey("x") && map.containsKey("y")) {
        x = coordinate(map.get("x"), "x");
        y = coordinate(map.get("y"), "y");
      } else if (map.containsKey("longitude") && map.containsKey("latitude")) {
        x = coordinate(map.get("longitude"), "longitude");
        y = coordinate(map.get("latitude"), "latitude");
      } else {
        throw new IllegalArgumentException("Cannot parse geometry from map: missing x/y or longitude/latitude keys");
      }
      return SPATIAL_CONTEXT.getShapeFactory().pointXY(x, y);
    }
    final String wkt = value.toString().trim();
    if (wkt.isEmpty())
      return null;
    final Shape shape;
    try {
      shape = SHAPE_READER.parse(wkt);
    } catch (final Exception e) {
      // raised inside a BUFFER, which Spatial4j reports as the cause of its own exception
      if (e.getCause() instanceof GeometryTooComplexException tooComplex)
        throw tooComplex;
      final Shape wrapped = splitAtAntimeridian(wkt);
      if (wrapped != null)
        return wrapped;
      throw new IllegalArgumentException("Cannot parse geometry from: " + wkt + " (" + e.getMessage() + ")", e);
    }
    GeometryComplexity.check(shape);
    return shape;
  }

  /**
   * The relation of {@code a} to {@code b}, as {@link Shape#relate(Shape)} answers it, for a pair of shapes within the
   * limits of {@link GeometryComplexity}.
   *
   * @throws IllegalArgumentException if the two shapes are too complex to compare
   */
  public static SpatialRelation relate(final Shape a, final Shape b) {
    GeometryComplexity.checkPair(a, b);
    return a.relate(b);
  }

  /**
   * Reads a WKT whose longitudes run past +/-180 (up to one turn of the globe either way) as the same shape cut at the
   * antimeridian, each part moved back into [-180, 180]: {@code POLYGON ((170 0, 190 0, 190 10, 170 10, 170 0))} is the
   * 20 degrees across the antimeridian, two polygons on either side of it. The way to write a crossing shape as one
   * polygon now that a wide polygon is read as written (issue #10210), as PostGIS's {@code ST_WrapX} does.
   *
   * @return null when the WKT is not such a shape: unreadable, a latitude out of range, a longitude past one turn
   */
  private static Shape splitAtAntimeridian(final String wkt) {
    final Geometry geometry;
    try {
      geometry = WKT_READER.get().read(wkt);
    } catch (final ParseException e) {
      return null;
    }
    final Envelope envelope = geometry.getEnvelopeInternal();
    if (envelope.isNull() || (envelope.getMinX() >= -180 && envelope.getMaxX() <= 180) || envelope.getMinY() < -90
        || envelope.getMaxY() > 90 || envelope.getMinX() < -540 || envelope.getMaxX() > 540)
      return null;

    // the cut below works on every point where the segments of the geometry meet
    GeometryComplexity.check(geometry);
    try {
      final GeometryFactory factory = geometry.getFactory();
      final List<Geometry> parts = new ArrayList<>(3);
      for (int shift = -360; shift <= 360; shift += 360)
        // the part that lands inside [-180, 180] once moved by 'shift'
        addPartInStrip(geometry, factory.toGeometry(new Envelope(-180 - shift, 180 - shift, -90, 90)),
            AffineTransformation.translationInstance(shift, 0), factory, parts);
      // the parts are laid on each other by the union, so they are counted together
      GeometryComplexity.check(factory.createGeometryCollection(parts.toArray(new Geometry[0])));
      // the union of a list takes geometries of every dimension, Geometry.union refuses a collection
      final Geometry result = parts.isEmpty() ? null : UnaryUnionOp.union(parts);
      return result == null ? null : SPATIAL_CONTEXT.getShapeFactory().makeShapeFromGeometry(result);
    } catch (final GeometryTooComplexException e) {
      throw e;
    } catch (final RuntimeException e) {
      // an invalid shape (a self-intersecting polygon) fails in the overlay: not a geometry, like any other unreadable one
      LogManager.instance().log(GeoUtils.class, Level.FINE, "Cannot split the geometry '%s' at the antimeridian: %s", wkt,
          e.getMessage());
      return null;
    }
  }

  /**
   * Adds to {@code parts} what lies of {@code geometry} inside {@code strip}, moved by {@code move}. A GEOMETRYCOLLECTION is cut
   * member by member, so each member is held to its own dimension: a polygon of a collection that touches the cut from beyond
   * leaves no line at the antimeridian, as it leaves none in a MULTIPOLYGON.
   */
  private static void addPartInStrip(final Geometry geometry, final Geometry strip, final AffineTransformation move,
      final GeometryFactory factory, final List<Geometry> parts) {
    if (geometry.getClass() == GeometryCollection.class) {
      for (int i = 0; i < geometry.getNumGeometries(); i++)
        addPartInStrip(geometry.getGeometryN(i), strip, move, factory, parts);
      return;
    }
    final Geometry part = sameDimension(geometry.intersection(strip), geometry.getDimension(), factory);
    if (!part.isEmpty())
      parts.add(move.transform(part));
  }

  /**
   * What is left of a shape cut at the antimeridian that is still the kind of shape it was: a polygon that lies beyond the cut and
   * touches it leaves a line (or a point) on it, which is its edge seen from the other side, not a part of the shape.
   */
  private static Geometry sameDimension(final Geometry part, final int dimension, final GeometryFactory factory) {
    if (part.getDimension() == dimension && part.getClass() != GeometryCollection.class)
      return part;
    final List<Geometry> kept = new ArrayList<>();
    for (int i = 0; i < part.getNumGeometries(); i++) {
      final Geometry member = part.getGeometryN(i);
      if (member.getDimension() == dimension)
        kept.add(member);
    }
    return factory.buildGeometry(kept);
  }

  /**
   * Whether {@code a} covers {@code b}: every point of {@code b} is a point of {@code a}, so a shape contains itself, as
   * OGC {@code ST_Contains}, JTS and PostGIS answer. The relation {@code geo.contains} answers; {@link #within} is its
   * converse.
   * <p>
   * Spatial4j's {@code relate} returns a single relation, in which CONTAINS and WITHIN are OGC's covers and covered-by.
   * For two equal shapes it answers one of the two, which one depending on the kinds of shape and their order (CONTAINS
   * for a polygon against itself, WITHIN for a box read as a rectangle against the same box written with an extra vertex),
   * and INTERSECTS for two equal points or two equal collections of shapes. Reading CONTAINS alone, and WITHIN alone for
   * {@code geo.within}, left a shape out of itself, and an indexed {@code geo.within(coords, <shape>)} missed the record
   * holding that very shape (issue #12271).
   */
  public static boolean contains(final Shape a, final Shape b) {
    final SpatialRelation relation = relate(a, b);
    if (relation == SpatialRelation.CONTAINS)
      return true;
    return relation == SpatialRelation.WITHIN ? sameSet(a, b) : equalShapes(relation, a, b);
  }

  /**
   * Whether {@code a} lies inside {@code b}: {@code within(a, b) == contains(b, a)}, so a shape is within itself. The
   * relation {@code geo.within} and the {@code isWithin()} method answer.
   */
  public static boolean within(final Shape a, final Shape b) {
    final SpatialRelation relation = relate(a, b);
    if (relation == SpatialRelation.WITHIN)
      return true;
    return relation == SpatialRelation.CONTAINS ? sameSet(a, b) : equalShapes(relation, a, b);
  }

  /**
   * Spatial4j answers INTERSECTS for two points that are equal (DISJOINT otherwise), and for two equal collections of
   * shapes (a mixed GEOMETRYCOLLECTION, a BUFFER of a line), which combine the relations of their members: a member
   * contained and another disjoint make INTERSECTS, where any other kind of shape answers CONTAINS for the same set of
   * points. Such a collection has no JTS form to compare, so it is the same set when it is the same shape as written.
   */
  private static boolean equalShapes(final SpatialRelation relation, final Shape a, final Shape b) {
    return relation == SpatialRelation.INTERSECTS && ((a instanceof Point && b instanceof Point) || a.equals(b));
  }

  /**
   * Whether two shapes, one of which covers the other, are the same set of points. A circle is compared as written, the
   * polygon JTS would make of it being an approximation, and so is a shape JTS has no geometry for (a collection of mixed
   * shapes, a buffered line): {@code getGeometryFrom} throws for it, where {@code geo.within} and {@code geo.contains}
   * answered false before shapes were compared.
   */
  private static boolean sameSet(final Shape a, final Shape b) {
    if (a.equals(b))
      return true;
    if (!hasJtsForm(a) || !hasJtsForm(b))
      return false;
    final JtsShapeFactory shapeFactory = SPATIAL_CONTEXT.getShapeFactory();
    return shapeFactory.getGeometryFrom(a).equalsTopo(shapeFactory.getGeometryFrom(b));
  }

  /** The shapes {@link JtsShapeFactory#getGeometryFrom} makes a geometry of, a circle excepted (it is only approximated). */
  private static boolean hasJtsForm(final Shape shape) {
    return shape instanceof JtsGeometry || shape instanceof Point || shape instanceof Rectangle;
  }

  /**
   * The great-circle distance between two shapes, in degrees of arc: 0 when they intersect, otherwise the distance
   * between their two closest points. {@code geo.dWithin} and {@code geo.distance} used to measure between the CENTRES
   * of the shapes, so a point inside a polygon was far from it and a point near its edge farther than it is (issue #10210).
   * <p>
   * The closest points are found on the longitude/latitude plane, the way the predicates read a shape, with the second
   * shape also tried one turn either way so that two shapes facing each other across the antimeridian are measured the
   * short way round. A circle is its centre less its radius. The distance between those two points is the great-circle
   * one, so it is exact for a point and, for a larger shape, close to the shortest distance on the sphere but not always
   * equal to it: the plane picks the nearest edge in degrees, and a degree of longitude is shorter the nearer the pole.
   * <p>
   * NaN when either shape is EMPTY: it has no position, so it is at no distance from anything and {@code geo.dWithin}
   * answers false for it (issue #12277).
   */
  public static double distanceDegrees(final Shape a, final Shape b) {
    if (a.isEmpty() || b.isEmpty())
      return Double.NaN;
    if (a instanceof Circle circle)
      return Math.max(0.0, distanceDegrees(circle.getCenter(), b) - circle.getRadius());
    if (b instanceof Circle circle)
      return Math.max(0.0, distanceDegrees(a, circle.getCenter()) - circle.getRadius());
    if (a instanceof Point p1 && b instanceof Point p2)
      return haversineDegrees(p1.getX(), p1.getY(), p2.getX(), p2.getY());
    if (relate(a, b).intersects())
      return 0.0;

    // a GEOMETRYCOLLECTION of mixed members is a ShapeCollection, which getGeometryFrom refuses (issue #15440)
    final Geometry ga = shapeToJts(a, true);
    final Geometry gb = shapeToJts(b, true);
    double min = Double.MAX_VALUE;
    for (int shift = -360; shift <= 360; shift += 360) {
      final Geometry moved = shift == 0 ? gb : AffineTransformation.translationInstance(shift, 0).transform(gb);
      final Coordinate[] closest = DistanceOp.nearestPoints(ga, moved);
      min = Math.min(min, haversineDegrees(closest[0].x, closest[0].y, closest[1].x - shift, closest[1].y));
    }
    return min;
  }

  /** The central angle between two lon/lat points, in degrees, by the haversine formula. */
  public static double haversineDegrees(final double lon1, final double lat1, final double lon2, final double lat2) {
    return Math.toDegrees(haversineRadians(lon1, lat1, lon2, lat2));
  }

  /** The central angle between two lon/lat points, in radians, by the haversine formula. */
  public static double haversineRadians(final double lon1, final double lat1, final double lon2, final double lat2) {
    final double deltaLat = Math.toRadians(lat2 - lat1);
    final double deltaLon = Math.toRadians(lon2 - lon1);
    // h is a squared sine, so it belongs to [0, 1], but the sum rounds a few ULPs outside: above 1 near the antipodes, and below 0
    // for a latitude past a pole (a raw map reaches here without the check point() makes). sqrt(h) or sqrt(1 - h) is NaN
    // there (issue #12972). Math.min and Math.max keep a NaN coordinate NaN, which is what an empty geometry answers (#12277)
    final double h = Math.max(0.0, Math.min(1.0, Math.pow(Math.sin(deltaLat / 2), 2)
        + Math.cos(Math.toRadians(lat1)) * Math.cos(Math.toRadians(lat2)) * Math.pow(Math.sin(deltaLon / 2), 2)));
    return 2 * Math.atan2(Math.sqrt(h), Math.sqrt(1 - h));
  }

  /**
   * Reads one coordinate of a point map. A non-numeric entry is an unparseable geometry like any other, so it has to
   * leave as {@link IllegalArgumentException}: callers that skip a value they cannot parse - a WHERE clause dropping a
   * row whose column holds junk - catch that, and a raw {@link ClassCastException} would escape them and fail the whole
   * query instead of the one row (issue #5600).
   */
  private static double coordinate(final Object value, final String key) {
    if (!(value instanceof Number number))
      throw new IllegalArgumentException(
          "Cannot parse geometry from map: '" + key + "' must be a number, got: " + (value == null ?
              "null" :
              value.getClass().getSimpleName()));
    return number.doubleValue();
  }

  /**
   * Convert a Shape to WKT string using the Spatial4j WKT writer.
   * Returns null if the shape is null.
   */
  public static String toWKT(final Shape shape) {
    if (shape == null)
      return null;
    return SPATIAL_CONTEXT.getFormats().getWriter(ShapeIO.WKT).toString(shape);
  }

  /**
   * Parse a WKT string or Shape into a JTS Geometry for advanced operations (buffer, envelope, etc.).
   * Returns null if the value is null.
   * <p>
   * A {@link Shape} is converted as it is by {@link #shapeToJts}, with no WKT round-trip. A WKT text is read by the JTS
   * reader, but for Spatial4j's {@code ENVELOPE} text (which the JTS WKT reader does not understand), converted by
   * {@link #rectangleToJts}, also as a member of a GEOMETRYCOLLECTION.
   * </p>
   */
  public static Geometry parseJtsGeometry(final Object value) {
    if (value == null)
      return null;
    if (value instanceof Shape shape)
      return shapeToJts(shape, false);
    final String wkt = value.toString().trim();
    if (wkt.isEmpty())
      return null;
    // Spatial4j's ENVELOPE (minX, maxX, maxY, minY), which JTS cannot read: read as the Rectangle it is
    if (wkt.startsWith("ENVELOPE")) {
      if (parseGeometry(wkt) instanceof Rectangle rect)
        return rectangleToJts(rect);
      throw new IllegalArgumentException("Invalid ENVELOPE WKT: " + wkt);
    }
    try {
      final Geometry geometry = WKT_READER.get().read(wkt);
      GeometryComplexity.check(geometry);
      return geometry;
    } catch (final ParseException e) {
      // an ENVELOPE member of a GEOMETRYCOLLECTION, which only Spatial4j reads: converted as the collection it is
      final Shape shape = parseShapeOrNull(wkt);
      if (shape instanceof ShapeCollection<?>)
        return shapeToJts(shape, false);
      throw new IllegalArgumentException("Cannot parse JTS geometry from WKT: " + wkt, e);
    }
  }

  private static Shape parseShapeOrNull(final String wkt) {
    try {
      return parseGeometry(wkt);
    } catch (final GeometryTooComplexException e) {
      throw e;
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * The JTS geometry of a Spatial4j shape, converted as it is: a {@link JtsGeometry} is the geometry it wraps, a
   * {@link Point} the JTS point of its coordinates, a {@link Rectangle} goes through {@link #rectangleToJts}, and a
   * {@link ShapeCollection} (what Spatial4j makes of a GEOMETRYCOLLECTION of mixed members) is the GEOMETRYCOLLECTION of
   * its members, each converted the same way. Written as WKT, a rectangle is {@code ENVELOPE}, which the JTS reader cannot
   * read, so a collection holding an axis-aligned box was refused (issue #15440); and the Spatial4j WKT writer keeps 6
   * decimals, so a point read back from it had moved.
   * <p>
   * Any other shape (a circle, a buffered line) has no exact JTS form: with {@code approximate} it is the polygon
   * {@link JtsShapeFactory#getGeometryFrom} approximates it with, which throws for a shape it has none for; without, it is
   * read back from its WKT, which the JTS reader refuses.
   */
  static Geometry shapeToJts(final Shape shape, final boolean approximate) {
    if (shape instanceof JtsGeometry jtsShape)
      return jtsShape.getGeom();
    if (shape instanceof Rectangle rect)
      return rectangleToJts(rect);
    if (shape instanceof Point point)
      return point.isEmpty() ?
          SPATIAL_CONTEXT.getGeometryFactory().createPoint() :
          SPATIAL_CONTEXT.getShapeFactory().getGeometryFrom(point);
    if (shape instanceof ShapeCollection<?> collection) {
      final Geometry[] members = new Geometry[collection.size()];
      for (int i = 0; i < members.length; i++)
        members[i] = shapeToJts(collection.get(i), approximate);
      return SPATIAL_CONTEXT.getGeometryFactory().createGeometryCollection(members);
    }
    if (approximate)
      return SPATIAL_CONTEXT.getShapeFactory().getGeometryFrom(shape);
    return readJts(toWKT(shape));
  }

  private static Geometry readJts(final String wkt) {
    try {
      return WKT_READER.get().read(wkt);
    } catch (final ParseException e) {
      throw new IllegalArgumentException("Cannot parse JTS geometry from WKT: " + wkt, e);
    }
  }

  /**
   * The JTS geometry of a Spatial4j rectangle. One that crosses the antimeridian ({@code minX > maxX}, as
   * {@code ENVELOPE (170, -170, 10, 0)}) is the MULTIPOLYGON of its two parts either side of it: the one polygon of its
   * corners, {@code 170 .. -170}, is the 340-degree band between those meridians on the longitude/latitude plane JTS works
   * on, so {@code geo.crosses}, {@code geo.equals}, {@code geo.asGeoJson} and the other JTS-backed functions answered for
   * the complement of the rectangle (issue #12270).
   * <p>
   * A crossing rectangle that starts or ends ON the antimeridian ({@code ENVELOPE (180, -170, 10, 0)}) has a part of no
   * width: it is the other part alone, one polygon, as a ring without an area is not a geometry the other {@code geo.*}
   * functions accept.
   */
  static Geometry rectangleToJts(final Rectangle rect) {
    final GeometryFactory factory = SPATIAL_CONTEXT.getGeometryFactory();
    final double minX = rect.getMinX();
    final double maxX = rect.getMaxX();
    final double minY = rect.getMinY();
    final double maxY = rect.getMaxY();
    if (!rect.getCrossesDateLine())
      return box(factory, minX, maxX, minY, maxY);
    if (maxX <= -180)
      return box(factory, minX, 180, minY, maxY);
    if (minX >= 180)
      return box(factory, -180, maxX, minY, maxY);
    return factory.createMultiPolygon(new Polygon[] { box(factory, minX, 180, minY, maxY), box(factory, -180, maxX, minY, maxY) });
  }

  private static Polygon box(final GeometryFactory factory, final double minX, final double maxX, final double minY,
      final double maxY) {
    return factory.createPolygon(new Coordinate[] { new Coordinate(minX, minY), new Coordinate(maxX, minY),
        new Coordinate(maxX, maxY), new Coordinate(minX, maxY), new Coordinate(minX, minY) });
  }

  /**
   * Convert a JTS Geometry to WKT string.
   */
  public static String jtsToWKT(final Geometry geometry) {
    if (geometry == null)
      return null;
    return WKT_WRITER.get().write(geometry);
  }

  /**
   * Format a double for WKT output: no trailing zeros, uses dot decimal separator.
   */
  public static String formatCoord(final double value) {
    // Remove trailing zeros while using US locale for decimal point
    final String s = String.format(Locale.US, "%.10f", value);
    // Strip trailing zeros after decimal point
    int end = s.length();
    while (end > 1 && s.charAt(end - 1) == '0') end--;
    if (s.charAt(end - 1) == '.') end--;
    return s.substring(0, end);
  }
}
