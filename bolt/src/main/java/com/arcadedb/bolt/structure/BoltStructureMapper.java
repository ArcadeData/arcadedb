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
package com.arcadedb.bolt.structure;

import com.arcadedb.bolt.packstream.PackStreamReader;
import com.arcadedb.bolt.packstream.PackStreamStructure;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.function.graph.ElementIdFunction;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VirtualEdge;
import com.arcadedb.graph.VirtualElement;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.utility.CollectionUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.*;

/**
 * Maps ArcadeDB objects to BOLT PackStream values.
 */
public class BoltStructureMapper {
  // Every key point() writes (CypherPointFunction), which is also what an inbound Point decodes to
  private static final Set<String> POINT_KEYS = Set.of("x", "y", "z", "longitude", "latitude", "height", "crs", "srid");

  /**
   * Convert an ArcadeDB value to a PackStream-compatible value.
   */
  public static Object toPackStreamValue(final Object value) {
    if (value == null) {
      return null;
    }

    // Handle graph elements
    if (value instanceof Vertex vertex) {
      return toNode(vertex);
    }

    if (value instanceof Edge edge) {
      return toRelationship(edge);
    }

    if (value instanceof Document document) {
      // Document without graph context - return as map
      return toProperties(document);
    }

    if (value instanceof Result result) {
      return resultToValue(result);
    }

    if (value instanceof TraversalPath path)
      return toPath(path);

    if (value instanceof RID rid) {
      return rid.toString();
    }

    if (value instanceof Identifiable identifiable) {
      final Document doc = identifiable.getRecord().asDocument();
      if (doc instanceof Vertex v) {
        return toNode(v);
      } else if (doc instanceof Edge e) {
        return toRelationship(e);
      }
      return toProperties(doc);
    }

    // Handle collections
    if (value instanceof List<?> list) {
      return toList(list);
    }

    if (value instanceof Collection<?> collection) {
      return toList(new ArrayList<>(collection));
    }

    // A byte[] is the BINARY scalar and travels as PackStream Bytes, so it is excluded here and handled below.
    if (value.getClass().isArray() && !(value instanceof byte[])) {
      return toList(CollectionUtils.arrayToList(value));
    }

    // Spatial Point: Cypher point() returns a plain Map (there is no Point class), so detect
    // structurally (a crs key plus numeric x/y or longitude/latitude) before the generic Map branch.
    final BoltPointStructure point = toPointStructure(value);
    if (point != null)
      return point;

    if (value instanceof Map<?, ?> map) {
      return toMap(map);
    }

    // Handle primitives and common types
    if (value instanceof Boolean || value instanceof String) {
      return value;
    }

    if (value instanceof Number number) {
      return toNumber(number);
    }

    if (value instanceof byte[] bytes) {
      return bytes;
    }

    // Handle temporal types as native Bolt PackStream structures (issue #4907) so a Neo4j client
    // receives a real date/time value instead of an ISO-8601 string. Cypher temporal wrappers
    // (from RETURN e.valid_at) are unwrapped to their java.time value first.
    final Object temporal = toTemporalStructure(value);
    if (temporal != null)
      return temporal;

    if (value instanceof UUID uuid) {
      return uuid.toString();
    }

    // Default: convert to string
    return value.toString();
  }

  /**
   * Convert an ArcadeDB Vertex to a BOLT Node.
   * <p>
   * For vertices with multiple labels (composite types), returns all labels
   * in the BOLT node. This provides Neo4j-compatible multi-label support.
   */
  public static BoltNode toNode(final Vertex vertex) {
    final long id = idOf(vertex);
    final String elementId = elementIdOf(vertex);

    // Every label the node answers to: its own type and its ancestors', minus the synthetic composite names
    final List<String> labels = Labels.getLabels(vertex);

    // Get properties
    final Map<String, Object> properties = toProperties(vertex);

    return new BoltNode(id, labels, properties, elementId);
  }

  /**
   * Convert an ArcadeDB Edge to a BOLT Relationship.
   */
  public static BoltRelationship toRelationship(final Edge edge) {
    final long id = idOf(edge);
    final String elementId = elementIdOf(edge);

    final long startNodeId;
    final long endNodeId;
    final String startNodeElementId;
    final String endNodeElementId;
    if (edge instanceof VirtualEdge virtualEdge) {
      // Either endpoint may itself be virtual: its ids are its own, not ones derived from a RID
      startNodeId = idOf(virtualEdge.getOutVertex());
      endNodeId = idOf(virtualEdge.getInVertex());
      startNodeElementId = elementIdOf(virtualEdge.getOutVertex());
      endNodeElementId = elementIdOf(virtualEdge.getInVertex());
    } else {
      final RID outRid = edge.getOut();
      final RID inRid = edge.getIn();
      startNodeId = ridToId(outRid);
      endNodeId = ridToId(inRid);
      startNodeElementId = outRid.toString();
      endNodeElementId = inRid.toString();
    }

    final String type = edge.getTypeName();
    final Map<String, Object> properties = toProperties(edge);

    return new BoltRelationship(id, startNodeId, endNodeId, type, properties, elementId, startNodeElementId, endNodeElementId);
  }

  /**
   * Convert an ArcadeDB Edge to a BOLT UnboundRelationship (for paths).
   */
  public static BoltUnboundRelationship toUnboundRelationship(final Edge edge) {
    final long id = idOf(edge);
    final String elementId = elementIdOf(edge);

    final String type = edge.getTypeName();
    final Map<String, Object> properties = toProperties(edge);

    return new BoltUnboundRelationship(id, type, properties, elementId);
  }

  /**
   * The numeric id of a relationship. A lightweight edge has no record position to encode (its id() is null, and encoding its
   * {@code #bucket:-1} marker throws): it gets a negative id hashed (FNV-1a, 63 bits) from the element id that names it, which
   * no record id, never negative, can equal (issue #12132).
   * <p>
   * The numeric id is a best effort, as a hash is: two lightweight edges whose element ids collide (about 2^-63 for a pair)
   * would share it. The element id is the identity of the relationship, and the one a client must send back to name it.
   */
  private static long relationshipId(final RID rid, final String elementId) {
    if (rid.getPosition() >= 0)
      return ridToId(rid);
    long hash = 0xcbf29ce484222325L;
    for (int i = 0; i < elementId.length(); i++) {
      hash ^= elementId.charAt(i);
      hash *= 0x100000001b3L;
    }
    return -1L - (hash & Long.MAX_VALUE);
  }

  /**
   * Convert a Cypher path result into a native Bolt Path structure. nodes and relationships are
   * deduplicated (Bolt requires unique lists); indices is a flat [relIndex, nodeIndex, ...] sequence
   * where relIndex is 1-based and signed by traversal direction (positive = the edge's OUT side is the
   * previous path node, negative = traversed backward) and nodeIndex is the 0-based index of the node
   * reached at that hop. The start node is index 0 and implicit.
   */
  public static BoltPath toPath(final TraversalPath path) {
    final List<Vertex> vertices = path.getVertices();
    final List<Edge> edges = path.getEdges();

    // A MATCH path always has a start vertex, but TraversalPath's default constructor allows an
    // empty path; guard it explicitly rather than let vertices.get(0) throw below.
    if (vertices.isEmpty())
      return new BoltPath(List.of(), List.of(), List.of());

    final List<BoltNode> nodes = new ArrayList<>();
    final Map<RID, Integer> nodeIndex = new HashMap<>();
    final List<BoltUnboundRelationship> rels = new ArrayList<>();
    // Keyed by what tells one relationship from another: the RID of a record-backed edge, and for a lightweight edge its
    // distinct key, so that two parallel twins of one path stay two relationships (issue #12132)
    final Map<Object, Integer> relIndex = new HashMap<>();
    final List<Long> indices = new ArrayList<>(edges.size() * 2);

    addPathNode(vertices.get(0), nodes, nodeIndex);

    // Invariant: vertices.size() == edges.size() + 1, guaranteed by TraversalPath construction, so
    // vertices.get(i + 1) below is always in range for i < edges.size().
    for (int i = 0; i < edges.size(); i++) {
      final Edge edge = edges.get(i);
      final Vertex from = vertices.get(i);
      final Vertex to = vertices.get(i + 1);

      final Object relKey = DistinctNumericKey.canonicalize(edge);
      Integer ri = relIndex.get(relKey);
      if (ri == null) {
        rels.add(toUnboundRelationship(edge));
        ri = rels.size(); // 1-based
        relIndex.put(relKey, ri);
      }
      final boolean forward = edge.getOut().equals(from.getIdentity());
      indices.add((long) (forward ? ri : -ri));
      indices.add((long) addPathNode(to, nodes, nodeIndex));
    }
    return new BoltPath(nodes, rels, indices);
  }

  private static int addPathNode(final Vertex vertex, final List<BoltNode> nodes, final Map<RID, Integer> nodeIndex) {
    final RID rid = vertex.getIdentity();
    Integer i = nodeIndex.get(rid);
    if (i == null) {
      nodes.add(toNode(vertex));
      i = nodes.size() - 1; // 0-based
      nodeIndex.put(rid, i);
    }
    return i;
  }

  /**
   * Convert a Document to a properties map.
   * <p>
   * A stored record is read once: {@code ImmutableDocument.get(name)} walks the record header from its first byte until it
   * meets the name, so asking for each name in turn cost a node or relationship of P properties P walks of the same record
   * (issue #12582, as #11738 and #12558 were on the HTTP, gRPC and Postgres paths). A value that does not decode (a damaged
   * record) is left out of the single read, where the read by name answered null: Bolt has no null property either way.
   */
  public static Map<String, Object> toProperties(final Document document) {
    return toProperties(document, null);
  }

  private static Map<String, Object> toProperties(final Document document, final List<Document> owners) {
    if (document instanceof ImmutableDocument stored) {
      final Map<String, Object> read = stored.propertiesAsMap();
      final Map<String, Object> properties = new LinkedHashMap<>(read.size() * 4 / 3 + 1);
      for (final Map.Entry<String, Object> entry : read.entrySet())
        // Skip internal properties
        if (!entry.getKey().startsWith("@"))
          properties.put(entry.getKey(), toPropertyValue(entry.getValue(), owners));
      return properties;
    }

    // A document held in memory (a mutable or a light edge, a wrapper that answers names its own way): its reads by name
    // walk nothing, and its getPropertyNames() and get() are the answer it gives
    final Map<String, Object> properties = new LinkedHashMap<>();
    for (final String propertyName : document.getPropertyNames()) {
      // Skip internal properties
      if (propertyName.startsWith("@"))
        continue;
      properties.put(propertyName, toPropertyValue(document.get(propertyName), owners));
    }
    return properties;
  }

  /**
   * The value of a property of a node, relationship or document. A record held in a property is a LINK: it travels as the text of
   * its RID, as a stored link does, and never as a nested node, which a property cannot hold in Bolt and which sent a record that
   * refers to itself (SET n.z = n) into a recursion without end, answered as a stack exhaustion (issue #14031).
   * <p>
   * The same holds at any depth of the value: a list, a set, an array and a map are walked here, so that a record in one of
   * them (SET n.z = [n], SET n.z = {k: n}) is a link too. Everything else is what {@link #toPackStreamValue(Object)} answers.
   * <p>
   * A document without an identity is content rather than a link: an embedded document, which never has one, and a record not
   * saved yet. It travels as the map of its properties, as an embedded document always did. {@code owners} holds the documents
   * of that kind being mapped above this value (null until the first one, so that a record of scalars and links allocates
   * nothing for it): one that comes back inside itself has no finite form and is left null.
   */
  private static Object toPropertyValue(final Object value, final List<Document> owners) {
    if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean || value instanceof RID)
      return toPackStreamValue(value);

    if (value instanceof Identifiable identifiable) {
      if (identifiable instanceof VirtualElement)
        // No RID to be linked by, and no property a virtual element holds can lead back to a stored record's own mapping
        return toPackStreamValue(value);
      final RID identity = identifiable.getIdentity();
      if (identity != null)
        return identity.toString();
      return identifiable instanceof Document content ? toContentProperties(content, owners) : null;
    }

    if (value instanceof Result result && result.isElement())
      return toPropertyValue(result.getElement().get(), owners);

    if (value instanceof Collection<?> collection) {
      final List<Object> converted = new ArrayList<>(collection.size());
      for (final Object element : collection)
        converted.add(toPropertyValue(element, owners));
      return converted;
    }

    // A byte[] is the BINARY scalar, and an array of primitives holds no record
    if (value instanceof Object[] array) {
      final List<Object> converted = new ArrayList<>(array.length);
      for (final Object element : array)
        converted.add(toPropertyValue(element, owners));
      return converted;
    }

    if (value instanceof Map<?, ?> map) {
      // A point() is a plain map of scalars, told apart by its keys
      final BoltPointStructure point = toPointStructure(value);
      if (point != null)
        return point;
      final Map<String, Object> converted = new LinkedHashMap<>(map.size() * 4 / 3 + 1);
      for (final Map.Entry<?, ?> entry : map.entrySet())
        converted.put(entry.getKey() != null ? entry.getKey().toString() : "null", toPropertyValue(entry.getValue(), owners));
      return converted;
    }

    return toPackStreamValue(value);
  }

  /**
   * The properties of a document held as content in a property (see {@link #toPropertyValue}), null when it is already being
   * mapped above.
   */
  private static Map<String, Object> toContentProperties(final Document content, final List<Document> owners) {
    final List<Document> path = owners != null ? owners : new ArrayList<>(2);
    for (int i = 0; i < path.size(); i++)
      if (path.get(i) == content)
        return null;

    path.add(content);
    try {
      return toProperties(content, path);
    } finally {
      path.remove(path.size() - 1);
    }
  }

  /**
   * Convert a Result to a value.
   */
  private static Object resultToValue(final Result result) {
    if (result.isElement()) {
      final Document element = result.getElement().get();
      if (element instanceof Vertex v) {
        return toNode(v);
      } else if (element instanceof Edge e) {
        return toRelationship(e);
      }
      return toProperties(element);
    }

    // For projections, return as map. The row's properties are read in one pass (issue #12582)
    final Map<String, Object> read = ResultInternal.propertiesOf(result);
    final Map<String, Object> map = new LinkedHashMap<>(read.size() * 4 / 3 + 1);
    for (final Map.Entry<String, Object> entry : read.entrySet())
      map.put(entry.getKey(), toPackStreamValue(entry.getValue()));
    return map;
  }

  /**
   * Convert a list to PackStream-compatible list.
   */
  private static List<Object> toList(final List<?> list) {
    final List<Object> result = new ArrayList<>(list.size());
    for (final Object item : list) {
      result.add(toPackStreamValue(item));
    }
    return result;
  }

  /**
   * Convert a map to PackStream-compatible map.
   */
  @SuppressWarnings("unchecked")
  private static Map<String, Object> toMap(final Map<?, ?> map) {
    final Map<String, Object> result = new LinkedHashMap<>();
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      final String key = entry.getKey() != null ? entry.getKey().toString() : "null";
      result.put(key, toPackStreamValue(entry.getValue()));
    }
    return result;
  }

  /**
   * Convert a Number to PackStream-compatible number.
   * <p>
   * <strong>Precision Loss Warning:</strong> BigInteger values that exceed Long.MAX_VALUE
   * and BigDecimal values are converted to double, which may lose precision for very large
   * or very precise numbers. This is a limitation of the BOLT protocol's numeric type system.
   * <p>
   * For example:
   * <ul>
   *   <li>BigInteger larger than 2^63-1 will lose precision when converted to double</li>
   *   <li>BigDecimal with high precision will be rounded to double precision (~15-17 digits)</li>
   * </ul>
   *
   * @param number the number to convert
   * @return a Long or Double compatible with BOLT PackStream
   */
  private static Object toNumber(final Number number) {
    if (number instanceof Byte || number instanceof Short || number instanceof Integer || number instanceof Long) {
      return number.longValue();
    }
    if (number instanceof Float || number instanceof Double) {
      return number.doubleValue();
    }
    if (number instanceof BigInteger bigInt) {
      // Try to fit in long, otherwise convert to double (with potential precision loss)
      try {
        return bigInt.longValueExact();
      } catch (final ArithmeticException e) {
        // Precision loss: BigInteger too large for long, converting to double
        return bigInt.doubleValue();
      }
    }
    if (number instanceof BigDecimal bigDec) {
      // Precision loss: BigDecimal always converted to double
      return bigDec.doubleValue();
    }
    // Default to double
    return number.doubleValue();
  }

  /**
   * Convert RID to the numeric ID {@code id(n)} returns for it, so a driver can pass the id of a returned node or
   * relationship back as {@code WHERE id(n) = $id} (#9010). The bucket/position split follows
   * {@code arcadedb.opencypher.idBucketBits}.
   */
  public static long ridToId(final RID rid) {
    if (rid == null)
      return -1;
    return IdFunction.encodeRidAsLong(rid);
  }

  /**
   * The id {@code id()} answers for a node or relationship: a virtual one (create.vNode, meta.graph) carries its own
   * negative id, as APOC's virtual entities do, a stored one the encoding of its RID.
   */
  private static long idOf(final Identifiable element) {
    if (element instanceof VirtualElement virtual)
      return virtual.getVirtualId();
    final RID rid = element.getIdentity();
    return relationshipId(rid, ElementIdFunction.of(rid));
  }

  /**
   * The element id {@code elementId()} answers, with the same split as {@link #idOf}.
   */
  private static String elementIdOf(final Identifiable element) {
    return element instanceof VirtualElement virtual ? virtual.getVirtualElementId() : ElementIdFunction.of(element.getIdentity());
  }

  // ---------------------------------------------------------------------------
  // Inbound direction: Bolt PackStream temporal structures -> java.time values.
  //
  // The PackStream reader returns every struct as an opaque StructureValue. Temporal
  // parameters (a Bolt client sending a native date/time as a query parameter) must be
  // decoded into java.time types, otherwise they reach the query engine as meaningless
  // objects and are silently dropped (see issue #4905).
  //
  // ArcadeDB negotiates Bolt v4.4 max, so clients use the legacy (pre-5.0) DateTime /
  // DateTimeZoneId encoding where the seconds field is the LOCAL epoch-second (the zone
  // offset is already folded in). The 5.0 "UTC" signatures ('I'/'i'), where the seconds
  // field is the true UTC epoch-second, are also handled defensively.
  //
  // Decoding must be applied on the parameter path, NOT in the generic reader: the
  // top-level ROUTE message signature (0x66) collides with the legacy DateTimeZoneId
  // signature (0x66, 'f'). Inside a parameter map a 0x66 struct is unambiguously a
  // temporal, so hydrating the parameters map keeps message parsing untouched.
  // ---------------------------------------------------------------------------

  private static final byte SIG_DATE                    = 0x44; // 'D'  [days]
  private static final byte SIG_TIME                    = 0x54; // 'T'  [nanoOfDay, offsetSeconds]
  private static final byte SIG_LOCAL_TIME              = 0x74; // 't'  [nanoOfDay]
  private static final byte SIG_LOCAL_DATE_TIME         = 0x64; // 'd'  [seconds, nanos]
  private static final byte SIG_DATE_TIME_OFFSET_LEGACY = 0x46; // 'F'  [secondsLocal, nanos, offsetSeconds]
  private static final byte SIG_DATE_TIME_ZONEID_LEGACY = 0x66; // 'f'  [secondsLocal, nanos, zoneId]
  private static final byte SIG_DATE_TIME_OFFSET_UTC    = 0x49; // 'I'  [secondsUtc,  nanos, offsetSeconds] (Bolt 5.0+)
  private static final byte SIG_DATE_TIME_ZONEID_UTC    = 0x69; // 'i'  [secondsUtc,  nanos, zoneId]        (Bolt 5.0+)

  private static final byte SIG_POINT_2D = 0x58; // 'X' [srid, x, y]
  private static final byte SIG_POINT_3D = 0x59; // 'Y' [srid, x, y, z]

  private static final byte SIG_DURATION = 0x45; // 'E' [months, days, seconds, nanoseconds]

  /**
   * Recognize a Cypher spatial point (a Map carrying numeric x/y or longitude/latitude, plus either a
   * recognized crs value - {@code cartesian}, {@code cartesian-3d}, {@code wgs-84}, {@code wgs-84-3d} in any letter
   * case, since a point stored before issue #11113 carries {@code WGS-84} - or a numeric srid key) and encode it as a native Bolt Point structure. This is deliberately tighter
   * than "any map with a crs key": an ordinary user map that happens to carry an unrelated crs value must
   * not be misencoded as a Point on the wire. Returns null when the value is not a point so the caller
   * falls through to generic Map handling.
   */
  static BoltPointStructure toPointStructure(final Object value) {
    if (!(value instanceof Map<?, ?> map) || !map.containsKey("crs"))
      return null;
    // A key no point carries makes it an ordinary map, which a Point would silently strip (a {crs: 'wgs-84', x: 1, y: 2,
    // label: 'home'} literal, since crs names match in any case, issue #11113)
    for (final Object key : map.keySet())
      if (!(key instanceof String name) || !POINT_KEYS.contains(name))
        return null;
    final Object crs = map.get("crs");
    if (!(crs instanceof String name && CypherPointFunction.sridOfCrs(name) != null) && !(map.get("srid") instanceof Number))
      return null;
    final Double x = pointCoord(map, "x", "longitude");
    final Double y = pointCoord(map, "y", "latitude");
    if (x == null || y == null)
      return null;
    final Double z = pointCoord(map, "z", "height");
    final int srid = pointSrid(map, z != null);
    return z == null ? new BoltPointStructure(srid, x, y) : new BoltPointStructure(srid, x, y, z);
  }

  private static Double pointCoord(final Map<?, ?> map, final String primary, final String alt) {
    Object v = map.get(primary);
    if (!(v instanceof Number))
      v = map.get(alt);
    return v instanceof Number n ? n.doubleValue() : null;
  }

  private static int pointSrid(final Map<?, ?> map, final boolean is3d) {
    if (map.get("srid") instanceof Number n)
      return n.intValue();
    final String crs = map.get("crs") != null ? map.get("crs").toString() : "";
    if (CypherPointFunction.isGeographicCrs(crs))
      return is3d ? 4979 : 4326;
    return is3d ? 9157 : 7203; // cartesian
  }

  /**
   * Outbound direction (issue #4907): encode a temporal value as its native Bolt PackStream structure so
   * a Neo4j client receives a real date/time instead of an ISO-8601 string. Accepts both raw
   * {@code java.time} / {@code java.util.Date} values (from a {@code RETURN e} element) and Cypher temporal
   * wrappers (from a scalar {@code RETURN e.valid_at}), which are unwrapped to their {@code java.time} value
   * first. Returns {@code null} when the value is not a temporal (so the caller can fall through).
   * <p>
   * <b>Encoding is tied to the negotiated protocol version.</b> DateTime / DateTimeZoneId values carry both
   * epoch bases (local and true UTC) computed here at build time; {@link BoltDateTimeStructure#writeTo} then
   * picks the legacy 'F'/'f' signature and local epoch-second for Bolt 4.x, or the 'I'/'i' signature and true
   * UTC epoch-second for Bolt 5.0+, based on the writer's negotiated major version. All other temporal kinds
   * (Date, Time, LocalTime, LocalDateTime, Duration) are version-invariant and stay on {@link BoltTemporalStructure}.
   */
  static PackStreamStructure toTemporalStructure(final Object rawValue) {
    // a CypherDuration stays as it is and is emitted as a SIG_DURATION struct below
    final Object value = CypherTemporalValue.toJavaTime(rawValue);

    if (value instanceof LocalDate d)
      return new BoltTemporalStructure(SIG_DATE, d.toEpochDay());
    if (value instanceof LocalTime t)
      return new BoltTemporalStructure(SIG_LOCAL_TIME, t.toNanoOfDay());
    if (value instanceof OffsetTime t)
      return new BoltTemporalStructure(SIG_TIME, t.toLocalTime().toNanoOfDay(), (long) t.getOffset().getTotalSeconds());
    if (value instanceof LocalDateTime ldt)
      return new BoltTemporalStructure(SIG_LOCAL_DATE_TIME, ldt.toEpochSecond(ZoneOffset.UTC), (long) ldt.getNano());
    if (value instanceof OffsetDateTime odt)
      return dateTimeWithOffset(odt.toLocalDateTime(), odt.getOffset());
    if (value instanceof ZonedDateTime zdt) {
      if (zdt.getZone() instanceof ZoneOffset offset)
        return dateTimeWithOffset(zdt.toLocalDateTime(), offset);
      return BoltDateTimeStructure.zoneId(zdt.toLocalDateTime().toEpochSecond(ZoneOffset.UTC), zdt.toEpochSecond(),
          zdt.getNano(), zdt.getZone().getId());
    }
    // A bare instant (Instant / java.util.Date) has no zone; Bolt has no pure-instant type, so it is
    // deliberately widened to a DateTime struct at UTC. The instant is preserved; the client receives a
    // zoned/offset datetime at UTC rather than a "naked" instant.
    if (value instanceof Instant i)
      return dateTimeWithOffset(LocalDateTime.ofInstant(i, ZoneOffset.UTC), ZoneOffset.UTC);
    // java.sql.Date / java.sql.Time extend java.util.Date but carry only one component; toInstant()
    // throws UnsupportedOperationException on them, so map to the date-only / time-only value first.
    if (value instanceof java.sql.Date sqlDate)
      return toTemporalStructure(sqlDate.toLocalDate());
    if (value instanceof java.sql.Time sqlTime)
      return toTemporalStructure(sqlTime.toLocalTime());
    if (value instanceof Date date)
      return dateTimeWithOffset(LocalDateTime.ofInstant(date.toInstant(), ZoneOffset.UTC), ZoneOffset.UTC);
    if (value instanceof Calendar calendar)
      // Preserve the calendar's own zone instead of forcing UTC.
      return toTemporalStructure(ZonedDateTime.ofInstant(calendar.toInstant(), calendar.getTimeZone().toZoneId()));
    if (value instanceof CypherDuration d)
      return new BoltTemporalStructure(SIG_DURATION, d.getMonths(), d.getDays(), d.getSeconds(), (long) d.getNanosAdjustment());

    return null;
  }

  private static BoltDateTimeStructure dateTimeWithOffset(final LocalDateTime local, final ZoneOffset offset) {
    // localEpoch: wall clock treated as UTC (legacy basis). utcEpoch: the true instant (5.0+ basis).
    return BoltDateTimeStructure.offset(local.toEpochSecond(ZoneOffset.UTC), local.toEpochSecond(offset),
        local.getNano(), offset.getTotalSeconds());
  }

  /**
   * Recursively convert a value read from a Bolt PackStream request into engine-friendly types,
   * decoding temporal structures into {@code java.time} values. Maps and lists are walked so nested
   * parameters are handled too. Non-temporal values are returned unchanged.
   * <p>
   * A map or a list is copied only when something inside it changes: the parameters of a request are almost always
   * plain values, and a bulk write of 500 rows of 1024 floats was copied whole, every map and every list of it, to
   * hand on the same values (issue #12641).
   */
  // identity says whether a value was converted: a copy is built only then, and equals() would walk every list of floats
  @SuppressWarnings({ "unchecked", "PMD.CompareObjectsWithEquals" })
  public static Object fromPackStreamValue(final Object value) {
    if (value instanceof PackStreamReader.StructureValue structure)
      return fromInboundStructure(structure);

    if (value instanceof Map<?, ?> map) {
      Map<String, Object> converted = null;
      int unchanged = 0;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final Object item = entry.getValue();
        final Object convertedItem = fromPackStreamValue(item);
        if (converted == null) {
          if (convertedItem == item && entry.getKey() instanceof String) {
            unchanged++;
            continue;
          }
          // the first entry that changes: the entries before it are copied as they are. They are counted, not compared
          // with this entry: not every map hands out the same entry object twice
          converted = new LinkedHashMap<>(map.size());
          for (final Map.Entry<?, ?> before : map.entrySet()) {
            if (unchanged-- == 0)
              break;
            converted.put((String) before.getKey(), before.getValue());
          }
        }
        converted.put(String.valueOf(entry.getKey()), convertedItem);
      }
      return converted != null ? converted : map;
    }

    if (value instanceof List<?> list) {
      List<Object> converted = null;
      for (int i = 0; i < list.size(); i++) {
        final Object item = list.get(i);
        final Object convertedItem = fromPackStreamValue(item);
        if (converted == null && convertedItem != item)
          converted = new ArrayList<>(list);
        if (converted != null)
          converted.set(i, convertedItem);
      }
      return converted != null ? converted : list;
    }

    return value;
  }

  /**
   * Decode a single inbound Bolt PackStream structure - temporal, Duration, or Point - into its
   * engine-friendly value ({@code java.time} value, {@link CypherDuration}, or a Point map).
   * Unknown (unrecognized) structures are returned as-is. A structure that carries the wrong field
   * count or field types for its signature (a misbehaving client) is also returned as-is
   * rather than propagating a raw {@code IndexOutOfBoundsException} / {@code ClassCastException} out of
   * RUN parsing - the parameter simply stays opaque instead of crashing the connection.
   */
  private static Object fromInboundStructure(final PackStreamReader.StructureValue structure) {
    final List<Object> f = structure.getFields();
    final byte signature = structure.getSignature();
    if (!hasExpectedArity(signature, f.size()))
      return structure;

    try {
      switch (signature) {
      case SIG_DATE:
        return LocalDate.ofEpochDay(asLong(f.get(0)));

      case SIG_LOCAL_TIME:
        return LocalTime.ofNanoOfDay(asLong(f.get(0)));

      case SIG_TIME:
        return OffsetTime.of(LocalTime.ofNanoOfDay(asLong(f.get(0))), ZoneOffset.ofTotalSeconds((int) asLong(f.get(1))));

      case SIG_LOCAL_DATE_TIME:
        return LocalDateTime.ofEpochSecond(asLong(f.get(0)), (int) asLong(f.get(1)), ZoneOffset.UTC);

      case SIG_DATE_TIME_OFFSET_LEGACY: {
        // Legacy: seconds is the local epoch-second; reconstruct the wall clock then stamp the offset. Decoded as a
        // ZonedDateTime whose zone is the offset (#12778), like Cypher datetime('...+05:30'), so a schemaless property
        // stores a ZONED DATETIME and keeps the offset instead of the UTC wall clock of an OffsetDateTime.
        final LocalDateTime local = LocalDateTime.ofEpochSecond(asLong(f.get(0)), (int) asLong(f.get(1)), ZoneOffset.UTC);
        return ZonedDateTime.of(local, ZoneOffset.ofTotalSeconds((int) asLong(f.get(2))));
      }

      case SIG_DATE_TIME_ZONEID_LEGACY: {
        final LocalDateTime local = LocalDateTime.ofEpochSecond(asLong(f.get(0)), (int) asLong(f.get(1)), ZoneOffset.UTC);
        return ZonedDateTime.of(local, ZoneId.of(String.valueOf(f.get(2))));
      }

      case SIG_DATE_TIME_OFFSET_UTC: {
        // UTC (Bolt 5.0+): seconds is the true UTC epoch-second. ZonedDateTime at the offset, see the legacy case.
        final Instant instant = Instant.ofEpochSecond(asLong(f.get(0)), asLong(f.get(1)));
        return ZonedDateTime.ofInstant(instant, ZoneOffset.ofTotalSeconds((int) asLong(f.get(2))));
      }

      case SIG_DATE_TIME_ZONEID_UTC: {
        final Instant instant = Instant.ofEpochSecond(asLong(f.get(0)), asLong(f.get(1)));
        return ZonedDateTime.ofInstant(instant, ZoneId.of(String.valueOf(f.get(2))));
      }

      case SIG_DURATION:
        return new CypherDuration(asLong(f.get(0)), asLong(f.get(1)), asLong(f.get(2)), asLong(f.get(3)));

      case SIG_POINT_2D:
        // The map point() builds for the srid, alias keys of a WGS-84 point included, so a Point parameter equals a stored or
        // constructed point (issue #13570). It carries the crs key toPointStructure needs to send an echoed Point back as one
        return CypherPointFunction.ofSrid((int) asLong(f.get(0)), asDouble(f.get(1)), asDouble(f.get(2)), null);

      case SIG_POINT_3D:
        return CypherPointFunction.ofSrid((int) asLong(f.get(0)), asDouble(f.get(1)), asDouble(f.get(2)), asDouble(f.get(3)));

      default:
        // Not a recognized temporal, Duration or Point signature: leave as-is.
        return structure;
      }
    } catch (final RuntimeException e) {
      // Malformed payload (e.g. non-numeric field, unresolvable zone id): leave opaque.
      return structure;
    }
  }

  /**
   * Number of fields each recognized signature (temporal, Duration, Point) is expected to carry.
   * Unrecognized signatures return {@code true} so they fall through to the default (opaque)
   * branch unchanged.
   */
  private static boolean hasExpectedArity(final byte signature, final int fieldCount) {
    return switch (signature) {
      case SIG_DATE, SIG_LOCAL_TIME -> fieldCount == 1;
      case SIG_TIME, SIG_LOCAL_DATE_TIME -> fieldCount == 2;
      case SIG_DATE_TIME_OFFSET_LEGACY, SIG_DATE_TIME_ZONEID_LEGACY, SIG_DATE_TIME_OFFSET_UTC, SIG_DATE_TIME_ZONEID_UTC ->
          fieldCount == 3;
      case SIG_DURATION, SIG_POINT_3D -> fieldCount == 4;
      case SIG_POINT_2D -> fieldCount == 3;
      default -> true;
    };
  }

  private static long asLong(final Object value) {
    return ((Number) value).longValue();
  }

  private static double asDouble(final Object value) {
    return ((Number) value).doubleValue();
  }
}
