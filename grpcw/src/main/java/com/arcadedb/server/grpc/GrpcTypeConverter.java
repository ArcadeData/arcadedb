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
package com.arcadedb.server.grpc;

import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.schema.Property;
import com.arcadedb.utility.NumberUtils;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * Utility class for converting between gRPC protobuf types and Java/ArcadeDB types.
 * This class is stateless and all methods are static.
 */
class GrpcTypeConverter {
  // The classes toGrpcString() has reported, so each is logged once per process rather than once per value
  private static final Set<Class<?>> REPORTED_STRING_FALLBACKS = ConcurrentHashMap.newKeySet();

  /**
   * The widest scale, in either direction, a {@code decimal_value} may carry. {@link GrpcDecimal#getScale()} is a bare int32 and a
   * BigDecimal of a large scale is a few bytes, but any arithmetic with it ({@code select :x + 1}) builds 10^scale, which costs
   * seconds of CPU at 10^7 and minutes at 10^8 for a request of a dozen bytes. The HTTP API refuses a JSON number whose exponent is
   * beyond 1,000 or that is longer than 1,000 characters ({@code JSONObject.parseNumber}); the widest number it accepts has up to
   * 1,000 digits after the point and an exponent of up to 1,000, so the bound here covers both. It is
   * {@link NumberUtils#MAX_DECIMAL_SCALE}, the bound the engine reads decimal text with, so a decimal has one width whichever
   * protocol it arrives through.
   */
  static final int MAX_DECIMAL_SCALE          = NumberUtils.MAX_DECIMAL_SCALE;
  /** The longest {@code unscaled_bytes} a {@code decimal_value} may carry: 512 bytes hold the 1,000 digits of the widest JSON number. */
  static final int MAX_DECIMAL_UNSCALED_BYTES = 512;
  /**
   * The longest text a decimal may arrive as. Parsing the digits is quadratic in their number, so megabytes of them cost what a
   * wide scale costs. The widest {@code decimal_value} accepted above is about 3,250 characters in plain notation (1,234 digits
   * followed by the 2,000 zeros of a scale of -2,000). It is {@link NumberUtils#MAX_DECIMAL_TEXT_LENGTH}, the engine's bound.
   */
  static final int MAX_DECIMAL_TEXT_LENGTH    = NumberUtils.MAX_DECIMAL_TEXT_LENGTH;

  private GrpcTypeConverter() {
    // Utility class - prevent instantiation
  }

  /**
   * Convert a protobuf Timestamp to milliseconds since epoch. A timestamp whose milliseconds do not fit a long is refused as a
   * mistake of the caller instead of wrapping around to another date.
   */
  static long tsToMillis(final Timestamp ts) {
    try {
      return Math.addExact(Math.multiplyExact(ts.getSeconds(), 1000L), ts.getNanos() / 1_000_000L);
    } catch (final ArithmeticException e) {
      throw timestampOutOfRange(ts, e);
    }
  }

  /**
   * Convert a protobuf Timestamp to an {@link Instant}, preserving full nanosecond precision.
   * Used on write paths for DATETIME_MICROS / DATETIME_NANOS columns so the engine can truncate
   * to the column's declared precision instead of losing sub-millisecond digits up front.
   */
  static Instant tsToInstant(final Timestamp ts) {
    if (ts == null)
      return null;
    try {
      return Instant.ofEpochSecond(ts.getSeconds(), ts.getNanos());
    } catch (final DateTimeException | ArithmeticException e) {
      throw timestampOutOfRange(ts, e);
    }
  }

  /**
   * Decodes a {@code timestamp_value}, as {@link GrpcTemporalCodec#decodeTimestamp} does, and refuses one that {@code java.time}
   * cannot hold as a mistake of the caller ({@code INVALID_ARGUMENT}): the {@code DateTimeException} it throws is not an
   * {@link IllegalArgumentException}, so it used to answer {@code INTERNAL}, as if the server had failed.
   */
  static Object decodeTimestamp(final Timestamp ts, final String logicalType) {
    try {
      return GrpcTemporalCodec.decodeTimestamp(ts, logicalType);
    } catch (final DateTimeException | ArithmeticException e) {
      throw timestampOutOfRange(ts, e);
    }
  }

  private static IllegalArgumentException timestampOutOfRange(final Timestamp ts, final RuntimeException cause) {
    return new IllegalArgumentException(
        "A timestamp_value of " + ts.getSeconds() + " seconds and " + ts.getNanos() + " nanos is out of range: " + cause.getMessage(), cause);
  }

  /**
   * Convert milliseconds since epoch to a protobuf Timestamp.
   */
  static Timestamp msToTimestamp(final long ms) {
    final long seconds = Math.floorDiv(ms, 1000L);
    final int nanos = (int) Math.floorMod(ms, 1000L) * 1_000_000;
    return Timestamp.newBuilder().setSeconds(seconds).setNanos(nanos).build();
  }

  /**
   * The approximate heap the properties of a record take once {@link #fromGrpcValue} has converted them, for a caller that bounds
   * the records it buffers. Every value is counted, none is sampled: the number and the size of the values are the caller's.
   */
  static long heapSizeOf(final Map<String, GrpcValue> properties) {
    long bytes = 0;
    for (final Map.Entry<String, GrpcValue> entry : properties.entrySet())
      bytes += 2 * HeapEstimator.REFERENCE_BYTES + heapSizeOf(entry.getKey()) + heapSizeOf(entry.getValue());
    return bytes;
  }

  /** The approximate heap a text takes: the String, its byte array and one byte a character. */
  static long heapSizeOf(final String text) {
    return 40L + text.length();
  }

  private static long heapSizeOf(final GrpcValue value) {
    return switch (value.getKindCase()) {
      case STRING_VALUE -> heapSizeOf(value.getStringValue());
      case BYTES_VALUE -> 16L + value.getBytesValue().size();
      case DECIMAL_VALUE -> 80L + value.getDecimalValue().getUnscaledBytes().size();
      case FLOAT_ARRAY_VALUE -> 16L + 4L * value.getFloatArrayValue().getValuesCount();
      case DOUBLE_ARRAY_VALUE -> 16L + 8L * value.getDoubleArrayValue().getValuesCount();
      case LIST_VALUE -> {
        // An ArrayList, and the ten slots of its first growth
        long bytes = 64L;
        for (final GrpcValue element : value.getListValue().getValuesList())
          bytes += HeapEstimator.REFERENCE_BYTES + heapSizeOf(element);
        yield bytes;
      }
      case MAP_VALUE -> heapSizeOfMap(value.getMapValue().getEntriesMap());
      case EMBEDDED_VALUE -> heapSizeOf(value.getEmbeddedValue().getType()) + heapSizeOfMap(value.getEmbeddedValue().getFieldsMap());
      case BOOL_VALUE, KIND_NOT_SET -> 0L;
      default -> 24L;
    };
  }

  private static long heapSizeOfMap(final Map<String, GrpcValue> entries) {
    // A LinkedHashMap, and the sixteen slots of its table
    long bytes = 128L;
    for (final Map.Entry<String, GrpcValue> entry : entries.entrySet())
      bytes += HeapEstimator.HASH_ENTRY_BYTES + heapSizeOf(entry.getKey()) + heapSizeOf(entry.getValue());
    return bytes;
  }

  /**
   * Convert a GrpcValue to a Java Object.
   */
  static Object fromGrpcValue(final GrpcValue v) {
    if (v == null)
      return null;

    switch (v.getKindCase()) {
    case BOOL_VALUE:
      return v.getBoolValue();
    case INT32_VALUE:
      return v.getInt32Value();
    case INT64_VALUE:
      return v.getInt64Value();
    case FLOAT_VALUE:
      return v.getFloatValue();
    case DOUBLE_VALUE:
      return v.getDoubleValue();
    case STRING_VALUE:
      // Issue #9969: a zoned datetime or a time of day travels as text tagged with its logical type
      return GrpcTemporalCodec.decodeString(v.getStringValue(), v.getLogicalType());
    case BYTES_VALUE:
      return v.getBytesValue().toByteArray();
    case TIMESTAMP_VALUE:
      // Issue #4149: an Instant keeps the full nanosecond precision, which Type.convert() truncates to a DATETIME_MICROS /
      // DATETIME_NANOS column's precision when storing. Issue #11956: a timestamp tagged "date" is a LocalDate
      return decodeTimestamp(v.getTimestampValue(), v.getLogicalType());
    case LINK_VALUE:
      return new RID(v.getLinkValue().getRid());
    case DECIMAL_VALUE: {
      final var d = v.getDecimalValue();
      return toBigDecimal(d);
    }
    case LIST_VALUE: {
      final var out = new ArrayList<>();
      for (final GrpcValue e : v.getListValue().getValuesList())
        out.add(fromGrpcValue(e));
      return out;
    }
    case FLOAT_ARRAY_VALUE:
      // Issue #11714: straight into the float[] an ARRAY_OF_FLOATS property and the vector functions take, no element boxed
      return GrpcPackedArrays.toFloats(v.getFloatArrayValue());
    case DOUBLE_ARRAY_VALUE:
      return GrpcPackedArrays.toDoubles(v.getDoubleArrayValue());
    case MAP_VALUE: {
      final var out = new LinkedHashMap<String, Object>();
      v.getMapValue().getEntriesMap().forEach((k, vv) -> out.put(k, fromGrpcValue(vv)));
      return out;
    }
    case EMBEDDED_VALUE: {
      final var out = new LinkedHashMap<String, Object>();
      // Issue #14733: the type travels as the "@type" entry an HTTP client sends, from which the engine builds the embedded
      // document and checks it against the property's ofType. Without it the map was stored as a plain map, or as the ofType.
      // Reserved first, so it leads the map as it does in the JSON of HTTP, and set again after the fields: the type the message
      // declares wins over a field that happens to be named "@type", as it does on a CreateRecord of a declared EMBEDDED property
      final String type = v.getEmbeddedValue().getType();
      if (!type.isEmpty())
        out.put(Property.TYPE_PROPERTY, type);
      v.getEmbeddedValue().getFieldsMap().forEach((k, vv) -> out.put(k, fromGrpcValue(vv)));
      if (!type.isEmpty())
        out.put(Property.TYPE_PROPERTY, type);
      return out;
    }
    case KIND_NOT_SET:
      return null;
    }
    return null;
  }

  /**
   * Convert a Java Object to a GrpcValue: the encoder of the RPCs that answer values rather than records (the search hits,
   * the time series rows). It shares its scalar and container arms with the record-aware encoder of
   * {@code ArcadeDbGrpcService} ({@link #toGrpcScalar}, {@link #toGrpcContainer}, {@link #toGrpcString}), so a value of a
   * given Java type is encoded the same way whichever RPC returned it (issue #11207).
   */
  static GrpcValue toGrpcValue(final Object o) {
    // a scalar is a message of its own: no budget is made for the one value of every sample or hit property
    final GrpcValue scalar = toGrpcScalar(o);
    if (scalar != null)
      return scalar;
    return toGrpcValue(o, GrpcEncodingBudget.ofDefault());
  }

  /**
   * As {@link #toGrpcValue(Object)} for the value of a facet bucket, which sits one message deeper in its response than the value
   * of a row or of a hit does ({@link GrpcEncodingBudget#FACET_VALUE_DEPTH}): its nesting is counted from there (issue #14141).
   */
  static GrpcValue toGrpcFacetValue(final Object o) {
    // a scalar is a message of its own, and the deepest one (a decimal, a timestamp) is far from the limit at this depth
    final GrpcValue scalar = toGrpcScalar(o);
    if (scalar != null)
      return scalar;
    return toGrpcValue(o, GrpcEncodingBudget.ofDefault().valuesAt(GrpcEncodingBudget.FACET_VALUE_DEPTH));
  }

  /**
   * As {@link #toGrpcValue(Object)}, charging every value it encodes to {@code budget}, which the caller shares between the
   * values of one outgoing message.
   */
  static GrpcValue toGrpcValue(final Object o, final GrpcEncodingBudget budget) {
    budget.chargeValue();

    final GrpcValue scalar = toGrpcScalar(o);
    if (scalar != null)
      return budget.chargeScalar(scalar);

    // a path as its {_type, nodes, relationships, length} map rather than its toString() (issue #9913). Its nodes and
    // relationships travel as RID links: this converter has no record encoding, and a record would fall to its toString()
    if (o instanceof TraversalPath path) {
      final Map<String, Object> map = path.toMap();
      final List<RID> nodes = new ArrayList<>(path.getVertices().size());
      for (final Vertex vertex : path.getVertices())
        nodes.add(vertex.getIdentity());
      final List<RID> relationships = new ArrayList<>(path.getEdges().size());
      for (final Edge edge : path.getEdges())
        relationships.add(edge.getIdentity());
      map.put(TraversalPath.NODES_KEY, nodes);
      map.put(TraversalPath.RELATIONSHIPS_KEY, relationships);
      return toGrpcValue(map, budget);
    }

    final GrpcValue container = toGrpcContainer(o, element -> toGrpcValue(element, budget), budget);
    if (container != null)
      return container;

    return budget.chargeScalar(toGrpcString(o));
  }

  /**
   * The scalar arms both encoders share: {@code null}, booleans, numbers, text, bytes, temporals, RIDs and decimals. Answers
   * {@code null} when {@code o} is none of them (a {@code null} {@code o} is a value with no kind set, not "none").
   */
  static GrpcValue toGrpcScalar(final Object o) {
    if (o == null)
      return GrpcValue.getDefaultInstance();

    if (o instanceof Boolean v)
      return GrpcValue.newBuilder().setBoolValue(v).build();
    if (o instanceof Integer v)
      return GrpcValue.newBuilder().setInt32Value(v).build();
    if (o instanceof Short v)
      return GrpcValue.newBuilder().setInt32Value(v).build();
    if (o instanceof Byte v)
      return GrpcValue.newBuilder().setInt32Value(v).build();
    if (o instanceof Long v)
      return GrpcValue.newBuilder().setInt64Value(v).build();
    if (o instanceof Float v)
      return GrpcValue.newBuilder().setFloatValue(v).build();
    if (o instanceof Double v)
      return GrpcValue.newBuilder().setDoubleValue(v).build();
    if (o instanceof CharSequence v)
      return GrpcValue.newBuilder().setStringValue(v.toString()).build();
    if (o instanceof byte[] v)
      return GrpcValue.newBuilder().setBytesValue(ByteString.copyFrom(v)).build();

    // Issue #9969: every java.time value goes through the one encoder the client shares, so a ZonedDateTime keeps its zone
    // and an OffsetTime/LocalTime arrives typed instead of as an untyped string.
    final GrpcValue temporal = GrpcTemporalCodec.encode(o);
    if (temporal != null)
      return temporal;

    if (o instanceof RID rid)
      return GrpcValue.newBuilder().setLinkValue(GrpcLink.newBuilder().setRid(GrpcLinkedRIDsInterceptor.text(rid)).build()).setLogicalType("rid")
          .build();

    if (o instanceof BigDecimal v)
      return GrpcValue.newBuilder().setDecimalValue(toGrpcDecimal(v)).setLogicalType("decimal").build();

    return null;
  }

  /**
   * The container arms both encoders share, each element encoded by {@code element}, through which the service recurses with
   * its projection settings: a {@link Map} as a map, and as a list any {@link Iterable} (a {@link List}, a {@code Set}, the
   * {@code JSONArray} a search hit's array property is, the lazy result of {@code out()}/{@code in()}), any {@link Iterator}
   * (a nested result set) and any Java array ({@code byte[]} is a scalar). Answers {@code null} when {@code o} is none of them.
   * The {@code Iterable} arm is what this converter lacked (issue #11207): a {@code JSONArray} is not a {@code List}, so an
   * array property of a search hit reached the client as its JSON text while the query path sent the same property as a list.
   * A {@code float[]} or {@code double[]} (a vector, an ARRAY_OF_FLOATS / ARRAY_OF_DOUBLES property) is sent packed to a call
   * that asked for it with {@link GrpcPackedArrays#HEADER}, and as a list otherwise (issue #11714).
   * <p>
   * Each element is encoded by {@code element} as it is reached, and charged to {@code budget} there (the map keys here), so the
   * encoding stops once the message would be larger than the budget allows. The nesting is counted here too, around the elements
   * of each container this method opens, so the encoding stops as well once a value would sit deeper than a client reads
   * (issue #14141). A {@code float[]}, {@code double[]}, {@code int[]} or {@code long[]} sent as a list is encoded without
   * {@code element}, so it is charged here, one value per element, before its first element is built (issue #13257).
   */
  static GrpcValue toGrpcContainer(final Object o, final Function<Object, GrpcValue> element, final GrpcEncodingBudget budget) {
    if (o instanceof Map<?, ?> map) {
      final GrpcMap.Builder mb = GrpcMap.newBuilder();
      budget.descend(GrpcEncodingBudget.MAP_LEVELS);
      try {
        for (final Map.Entry<?, ?> entry : map.entrySet()) {
          final String key = String.valueOf(entry.getKey());
          budget.charge(key.length());
          mb.putEntries(key, element.apply(entry.getValue()));
        }
      } finally {
        budget.ascend(GrpcEncodingBudget.MAP_LEVELS);
      }
      return GrpcValue.newBuilder().setMapValue(mb.build()).build();
    }

    if (o instanceof Iterable<?> iterable)
      return toGrpcList(iterable.iterator(), element, budget);
    if (o instanceof Iterator<?> iterator)
      return toGrpcList(iterator, element, budget);

    if (o.getClass().isArray()) {
      if (o instanceof float[] floats && GrpcPackedArraysInterceptor.requested())
        return budget.placed(GrpcPackedArrays.encode(floats));
      if (o instanceof double[] doubles && GrpcPackedArraysInterceptor.requested())
        return budget.placed(GrpcPackedArrays.encode(doubles));
      final GrpcList.Builder lb = GrpcList.newBuilder();
      // The numeric arrays a vector is (issue #13257) go element by element without Array.get's boxing, and without the builder
      // toGrpcScalar makes per element: a 1,024-dimension embedding is 1,024 messages, so each object saved is paid a thousand times
      // per row. Each element is the value toGrpcScalar answers for the boxed one: float_value, double_value, int32_value, int64_value.
      // These arms never call element, which is where the budget is charged for every other element, so each array is charged
      // here what its elements would be (one value each), before the first one is built: a result of vectors is refused at the
      // ceiling, not after it has been encoded in full. The nesting is counted around the elements too (issue #14141).
      final GrpcValue.Builder scalar = GrpcValue.newBuilder();
      budget.descend(GrpcEncodingBudget.LIST_LEVELS);
      try {
        if (o instanceof float[] floats) {
          chargeElements(budget, floats.length);
          for (final float v : floats)
            lb.addValues(scalar.setFloatValue(v).build());
        } else if (o instanceof double[] doubles) {
          chargeElements(budget, doubles.length);
          for (final double v : doubles)
            lb.addValues(scalar.setDoubleValue(v).build());
        } else if (o instanceof int[] ints) {
          chargeElements(budget, ints.length);
          for (final int v : ints)
            lb.addValues(scalar.setInt32Value(v).build());
        } else if (o instanceof long[] longs) {
          chargeElements(budget, longs.length);
          for (final long v : longs)
            lb.addValues(scalar.setInt64Value(v).build());
        } else {
          final int len = Array.getLength(o);
          for (int i = 0; i < len; i++)
            lb.addValues(element.apply(Array.get(o, i)));
        }
      } finally {
        budget.ascend(GrpcEncodingBudget.LIST_LEVELS);
      }
      // a primitive numeric array keeps its class on the client (issue #12189)
      final GrpcValue.Builder vb = GrpcValue.newBuilder().setListValue(lb.build());
      final String logicalType = GrpcArrayCodec.logicalTypeOf(o);
      if (logicalType != null)
        vb.setLogicalType(logicalType);
      return vb.build();
    }

    return null;
  }

  /**
   * What the elements of a numeric array cost: one value each, and the first one meets the depth limit as every value an encoder
   * writes does ({@link GrpcEncodingBudget#chargeValue()}), because these arms never call {@code element}, where that happens for
   * every other element. An empty array at the last level is still sent.
   */
  private static void chargeElements(final GrpcEncodingBudget budget, final int length) {
    if (length == 0)
      return;
    budget.chargeValue();
    budget.charge((long) (length - 1) * GrpcEncodingBudget.VALUE_COST);
  }

  private static GrpcValue toGrpcList(final Iterator<?> iterator, final Function<Object, GrpcValue> element,
      final GrpcEncodingBudget budget) {
    final GrpcList.Builder lb = GrpcList.newBuilder();
    budget.descend(GrpcEncodingBudget.LIST_LEVELS);
    try {
      while (iterator.hasNext())
        lb.addValues(element.apply(iterator.next()));
    } finally {
      budget.ascend(GrpcEncodingBudget.LIST_LEVELS);
    }
    return GrpcValue.newBuilder().setListValue(lb.build()).build();
  }

  /**
   * The last arm of both encoders: the value as its text. A character, an enum, a UUID or a number of a kind the wire has no
   * field for are text by design. Any other type reaching here has no encoding of its own and is reported once per class at
   * WARNING (issue #11207): its {@code toString()} may be an identity hash rather than its content, which is how a lazy
   * {@code Iterable} once reached the client as {@code "com.arcadedb.graph.GraphEngine$10@63e44da5"} (#11044).
   */
  static GrpcValue toGrpcString(final Object o) {
    if (!(o instanceof Character || o instanceof Enum<?> || o instanceof UUID || o instanceof Number)
        && REPORTED_STRING_FALLBACKS.add(o.getClass()))
      LogManager.instance().log(GrpcTypeConverter.class, Level.WARNING,
          "gRPC encoding: a value of class %s has no encoding of its own and is sent as its text", o.getClass().getName());
    return GrpcValue.newBuilder().setStringValue(String.valueOf(o)).build();
  }

  /**
   * Convert a map of GrpcValue parameters to Java objects.
   */
  static Map<String, Object> convertParameters(final Map<String, GrpcValue> protoParams) {
    final Map<String, Object> params = new HashMap<>();
    for (final Map.Entry<String, GrpcValue> entry : protoParams.entrySet()) {
      params.put(entry.getKey(), fromGrpcValue(entry.getValue()));
    }
    return params;
  }

  /**
   * Calculate the UTF-8 byte length of a string without allocating an intermediate {@code byte[]}.
   * Reproduces {@code String.getBytes(StandardCharsets.UTF_8).length} exactly, including the
   * single replacement byte the JDK encoder emits for an unpaired surrogate.
   */
  static int bytesOf(final String s) {
    if (s == null)
      return 0;
    final int len = s.length();
    int bytes = 0;
    for (int i = 0; i < len; i++) {
      final char c = s.charAt(i);
      if (c < 0x80)
        bytes += 1;
      else if (c < 0x800)
        bytes += 2;
      else if (Character.isHighSurrogate(c)) {
        if (i + 1 < len && Character.isLowSurrogate(s.charAt(i + 1))) {
          // Valid surrogate pair: one supplementary code point encodes to 4 bytes.
          bytes += 4;
          i++;
        } else
          // Unpaired high surrogate: encoder emits a single replacement byte.
          bytes += 1;
      } else if (Character.isLowSurrogate(c))
        // Unpaired low surrogate: encoder emits a single replacement byte.
        bytes += 1;
      else
        bytes += 3;
    }
    return bytes;
  }

  /**
   * Encode a {@link BigDecimal} into a {@link GrpcDecimal} without loss. The unscaled value is stored
   * in the {@code unscaled} sint64 field when it fits in 63 bits; otherwise it is stored losslessly in
   * the {@code unscaled_bytes} field (big-endian two's-complement). This preserves exact precision and
   * scale for values whose unscaled magnitude exceeds a signed 64-bit integer (issue #5046, COR-10).
   */
  static GrpcDecimal toGrpcDecimal(final BigDecimal v) {
    final BigInteger unscaled = v.unscaledValue();
    final GrpcDecimal.Builder b = GrpcDecimal.newBuilder().setScale(v.scale());
    if (unscaled.bitLength() <= 63)
      b.setUnscaled(unscaled.longValue());
    else
      b.setUnscaledBytes(ByteString.copyFrom(unscaled.toByteArray()));
    return b.build();
  }

  /**
   * Reconstruct a {@link BigDecimal} from a {@link GrpcDecimal}, reading the unscaled value from the
   * {@code unscaled_bytes} field when present (values that exceed 63 bits) and otherwise from the
   * {@code unscaled} sint64 field (issue #5046, COR-10).
   */
  static BigDecimal toBigDecimal(final GrpcDecimal d) {
    if (d.getScale() > MAX_DECIMAL_SCALE || d.getScale() < -MAX_DECIMAL_SCALE)
      throw new IllegalArgumentException("A decimal_value scale of " + d.getScale() + " is out of range: its magnitude must not exceed "
          + MAX_DECIMAL_SCALE + ", the bound the HTTP API applies to the exponent of a JSON number");
    if (d.getUnscaledBytes().size() > MAX_DECIMAL_UNSCALED_BYTES)
      throw new IllegalArgumentException("A decimal_value of " + d.getUnscaledBytes().size() + " unscaled bytes is out of range: it must not exceed "
          + MAX_DECIMAL_UNSCALED_BYTES + " bytes (about 1,000 digits), the bound the HTTP API applies to a JSON number");
    return toUnboundedBigDecimal(d);
  }

  /**
   * {@link #toBigDecimal} without its bounds, for a {@code decimal_value} the server itself encoded: the bounds are for what a
   * client sends, and a record may hold a decimal beyond them that reached it another way. Describing such a value in a log line
   * must not fail the statement that returns it.
   */
  static BigDecimal toUnboundedBigDecimal(final GrpcDecimal d) {
    final BigInteger unscaled = d.getUnscaledBytes().isEmpty()
        ? BigInteger.valueOf(d.getUnscaled())
        : new BigInteger(d.getUnscaledBytes().toByteArray());
    return new BigDecimal(unscaled, d.getScale());
  }

  /**
   * Reads a decimal that arrived as text, within the bounds {@link #toBigDecimal} applies to a {@code decimal_value}: the text is
   * no longer than {@link #MAX_DECIMAL_TEXT_LENGTH}, checked before any digit is parsed, and its scale is within
   * {@link #MAX_DECIMAL_SCALE}. Text that is not a number is a {@link NumberFormatException}, as it always was.
   */
  static BigDecimal parseBoundedDecimal(final String text) {
    if (text.length() > MAX_DECIMAL_TEXT_LENGTH)
      throw new IllegalArgumentException("A decimal of " + text.length() + " characters is out of range: it must not exceed "
          + MAX_DECIMAL_TEXT_LENGTH + " characters");
    return requireBoundedScale(new BigDecimal(text));
  }

  /**
   * Refuses a decimal whose scale is beyond {@link #MAX_DECIMAL_SCALE}, the bound {@link #toBigDecimal} applies to a
   * {@code decimal_value}, for a decimal that arrived as text: the arithmetic of a statement rescales an operand to the other's
   * scale, which is a number of 10^scale.
   */
  static BigDecimal requireBoundedScale(final BigDecimal value) {
    if (value.scale() > MAX_DECIMAL_SCALE || value.scale() < -MAX_DECIMAL_SCALE)
      throw new IllegalArgumentException("A decimal of scale " + value.scale() + " is out of range: its magnitude must not exceed "
          + MAX_DECIMAL_SCALE + ", the bound the HTTP API applies to the exponent of a JSON number");
    return value;
  }
}
