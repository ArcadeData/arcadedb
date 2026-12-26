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
package com.arcadedb.remote.grpc.utils;

import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.grpc.GrpcArrayCodec;
import com.arcadedb.server.grpc.GrpcDecimal;
import com.arcadedb.server.grpc.GrpcEmbedded;
import com.arcadedb.server.grpc.GrpcLink;
import com.arcadedb.server.grpc.GrpcList;
import com.arcadedb.server.grpc.GrpcMap;
import com.arcadedb.server.grpc.GrpcPackedArrays;
import com.arcadedb.server.grpc.GrpcRecord;
import com.arcadedb.server.grpc.GrpcTemporalCodec;
import com.arcadedb.server.grpc.GrpcValue;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.stream.JsonReader;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import com.arcadedb.log.LogManager;

import java.io.IOException;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.logging.Level;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ProtoUtils {


  // A number of a record sent as JSON (a vertex inside a map, a list or a path) is read by the decoder every JSON reader of ArcadeDB
  // shares: a whole number is a Long, a DECIMAL or a double token that a double cannot hold digit for digit stays a BigDecimal
  private static final Gson GSON = new GsonBuilder().disableHtmlEscaping().serializeNulls().
      setObjectToNumberStrategy(ProtoUtils::readJsonNumber).create();

  /**
   * Reads a JSON number token with {@link JSONObject#parseNumber(String)}, the decoder the HTTP client uses. A whole number in the
   * int range is widened to a Long, the type this client has always answered for it.
   */
  private static Number readJsonNumber(final JsonReader in) throws IOException {
    final Number number = JSONObject.parseNumber(in.nextString());
    return number instanceof Integer ? Long.valueOf(number.longValue()) : number;
  }

  // Logging config via system properties (optional)
  private static final int     LOG_STR_PREVIEW       = Integer.getInteger("arcadedb.grpc.log.preview", 96);
  private static final boolean LOG_SHOW_STR_AT_DEBUG = Boolean.getBoolean("arcadedb.grpc.log.showString");

  // Optional per-thread context for logs
  private static final ThreadLocal<String> LOG_CTX = new ThreadLocal<>();

  public static AutoCloseable pushLogContext(String ctx) {
    final String prev = LOG_CTX.get();
    LOG_CTX.set(ctx);
    return () -> LOG_CTX.set(prev);
  }

  private static String ctx() {
    String c = LOG_CTX.get();
    return c == null || c.isEmpty() ? "" : " " + c;
  }

  private static String summarizeJava(Object o) {
    if (o == null)
      return "null";
    try {
      if (o instanceof CharSequence s) {
        if (LOG_SHOW_STR_AT_DEBUG) {
          String txt = s.toString();
          return "String(" + s.length() + ")=\"" + (txt.length() > LOG_STR_PREVIEW ? txt.substring(0, LOG_STR_PREVIEW) + "…" : txt)
              + "\"";
        }
        return "String(" + s.length() + ")";
      }
      if (o instanceof byte[] b)
        return "bytes[" + b.length + "]";
      if (o instanceof Collection<?> c)
        return o.getClass().getSimpleName() + "[size=" + c.size() + "]";
      if (o instanceof Map<?, ?> m)
        return o.getClass().getSimpleName() + "[size=" + m.size() + "]";
      if (o instanceof Record r)
        return o.getClass().getSimpleName() + "(" + r.getIdentity() + ")";
      // A VALUE IS SHOWN ONLY ON OPT-IN, LIKE A STRING: THESE TRACES ARE REACHABLE AT FINE SINCE #9984
      return LOG_SHOW_STR_AT_DEBUG ? o.getClass().getSimpleName() + "(" + o + ")" : o.getClass().getSimpleName();
    } catch (Exception e) {
      return o.getClass().getSimpleName();
    }
  }

  private static String summarizeGrpc(GrpcValue v) {
    if (v == null)
      return "GrpcValue(null)";
    if (!LOG_SHOW_STR_AT_DEBUG)
      return switch (v.getKindCase()) {
        case STRING_VALUE -> "STRING(" + v.getStringValue().length() + ")";
        case BYTES_VALUE -> "BYTES[" + v.getBytesValue().size() + "]";
        case LIST_VALUE -> "LIST[size=" + v.getListValue().getValuesCount() + "]";
        case FLOAT_ARRAY_VALUE -> "FLOAT_ARRAY[size=" + v.getFloatArrayValue().getValuesCount() + "]";
        case DOUBLE_ARRAY_VALUE -> "DOUBLE_ARRAY[size=" + v.getDoubleArrayValue().getValuesCount() + "]";
        case MAP_VALUE -> "MAP[size=" + v.getMapValue().getEntriesCount() + "]";
        case EMBEDDED_VALUE -> "EMBEDDED[type=" + v.getEmbeddedValue().getType() + ", size=" + v.getEmbeddedValue().getFieldsCount() + "]";
        case LINK_VALUE -> "LINK(" + v.getLinkValue().getRid() + ")";
        default -> v.getKindCase().name();
      };
    switch (v.getKindCase()) {
    case BOOL_VALUE:
      return "BOOL(" + v.getBoolValue() + ")";
    case INT32_VALUE:
      return "INT32(" + v.getInt32Value() + ")";
    case INT64_VALUE:
      return "INT64(" + v.getInt64Value() + ")";
    case FLOAT_VALUE:
      return "FLOAT(" + v.getFloatValue() + ")";
    case DOUBLE_VALUE:
      return "DOUBLE(" + v.getDoubleValue() + ")";
    case STRING_VALUE: {
      final String s = v.getStringValue();
      return "STRING(" + s.length() + ")=\"" + (s.length() > LOG_STR_PREVIEW ? s.substring(0, LOG_STR_PREVIEW) + "…" : s) + "\"";
    }
    case BYTES_VALUE:
      return "BYTES[" + v.getBytesValue().size() + "]";
    case TIMESTAMP_VALUE:
      return "TIMESTAMP(" + v.getTimestampValue().getSeconds() + "." + v.getTimestampValue().getNanos() + ")";
    case LIST_VALUE:
      return "LIST[size=" + v.getListValue().getValuesCount() + "]";
    case FLOAT_ARRAY_VALUE:
      return "FLOAT_ARRAY[size=" + v.getFloatArrayValue().getValuesCount() + "]";
    case DOUBLE_ARRAY_VALUE:
      return "DOUBLE_ARRAY[size=" + v.getDoubleArrayValue().getValuesCount() + "]";
    case MAP_VALUE:
      return "MAP[size=" + v.getMapValue().getEntriesCount() + "]";
    case EMBEDDED_VALUE:
      return "EMBEDDED[type=" + v.getEmbeddedValue().getType() + ", size=" + v.getEmbeddedValue().getFieldsCount() + "]";
    case LINK_VALUE:
      return "LINK(" + v.getLinkValue().getRid() + ")";
    case DECIMAL_VALUE:
      return "DECIMAL(" + toBigDecimal(v.getDecimalValue()) + ")";
    case KIND_NOT_SET:
    default:
      return "GrpcValue(KIND_NOT_SET)";
    }
  }

  private static GrpcValue dbgEnc(String where, Object in, GrpcValue out) {
    if (LogManager.instance().isLoggable(ProtoUtils.class, Level.FINE))
      LogManager.instance().log(ProtoUtils.class, Level.FINE, "CLIENT GRPC-ENC [%s]%s in=%s -> out=%s", where, ctx(), summarizeJava(in), summarizeGrpc(out));
    return out;
  }

  private static Object dbgDec(String where, GrpcValue in, Object out) {
    if (LogManager.instance().isLoggable(ProtoUtils.class, Level.FINE))
      LogManager.instance().log(ProtoUtils.class, Level.FINE, "CLIENT GRPC-DEC [%s]%s in=%s -> out=%s", where, ctx(), summarizeGrpc(in), summarizeJava(out));
    return out;
  }

  /**
   * Converts an ArcadeDB Record into a gRPC GrpcRecord message, its {@code float[]} / {@code double[]} properties as lists.
   *
   * @param rec ArcadeDB record (Document, Vertex, or Edge)
   *
   * @return Proto GrpcRecord message
   */
  public static GrpcRecord toProtoRecord(final Record rec) {
    return toProtoRecord(rec, false);
  }

  /**
   * Converts an ArcadeDB Record into a gRPC GrpcRecord message.
   *
   * @param rec          ArcadeDB record (Document, Vertex, or Edge)
   * @param packedArrays see {@link #toGrpcValue(Object, boolean)}
   *
   * @return Proto GrpcRecord message
   */
  public static GrpcRecord toProtoRecord(Record rec, final boolean packedArrays) {

    if (rec == null) {
      throw new IllegalArgumentException("Record cannot be null");
    }

    GrpcRecord.Builder builder = GrpcRecord.newBuilder();

    // Set RID if available
    if (rec.getIdentity() != null) {
      builder.setRid(rec.getIdentity().toString());
    }

    // Determine logical type/class name
    String typeName = null;

    if (rec instanceof Vertex) {
      Vertex vertex = rec.asVertex();
      if (vertex != null && vertex.getType() != null) {
        typeName = vertex.getType().getName();
      }
    } else if (rec instanceof Edge) {
      Edge edge = rec.asEdge();
      if (edge != null && edge.getType() != null) {
        typeName = edge.getType().getName();
      }
    } else if (rec instanceof Document) {
      Document doc = rec.asDocument();
      if (doc != null && doc.getType() != null) {
        typeName = doc.getType().getName();
      }
    }

    if (typeName != null && !typeName.isEmpty()) {
      builder.setType(typeName);
    }

    // Convert properties
    if (rec instanceof Document) {
      Document doc = (Document) rec;
      for (String propName : doc.getPropertyNames()) {
        Object value = doc.get(propName);

        builder.putProperties(propName, toGrpcValue(value, packedArrays));
      }
    }

    return builder.build();
  }

  /**
   * Converts a Map into a gRPC GrpcRecord message.
   *
   * @param map  Map with properties
   * @param rid  Optional RID
   * @param type Optional type name
   *
   * @return Proto GrpcRecord message
   */
  public static GrpcRecord mapToProtoRecord(Map<String, Object> map, String rid, String type) {
    GrpcRecord.Builder builder = GrpcRecord.newBuilder();

    if (rid != null && !rid.isEmpty()) {
      builder.setRid(rid);
    }

    if (type != null && !type.isEmpty()) {
      builder.setType(type);
    }

    for (Map.Entry<String, Object> entry : map.entrySet()) {
      builder.putProperties(entry.getKey(), toGrpcValue(entry.getValue()));
    }

    return builder.build();
  }

  /**
   * Converts a Java Object into a GrpcValue for GrpcRecord.properties map, a {@code float[]} / {@code double[]} as a list: the
   * encoding every server decodes.
   *
   * @see #toGrpcValue(Object, boolean)
   */
  public static GrpcValue toGrpcValue(final Object value) {
    return toGrpcValue(value, false);
  }

  /**
   * Converts a Java Object into a GrpcValue for GrpcRecord.properties map.
   * <p>
   * Supports primitives, strings, numbers, booleans, lists, maps, dates, and
   * RIDs.
   *
   * @param value        Object value
   * @param packedArrays whether a {@code float[]} / {@code double[]}, at any depth, travels as {@code float_array_value} /
   *                     {@code double_array_value} rather than as a list (issue #11714). Pass {@code true} only for a server
   *                     that announced it decodes them: an older one reads them as a null
   *
   * @return GrpcValue
   */
  public static GrpcValue toGrpcValue(Object value, final boolean packedArrays) {
    GrpcValue.Builder b = GrpcValue.newBuilder();
    if (value == null)
      return dbgEnc("toGrpcValue", value, b.build());

    if (value instanceof Boolean v)
      return dbgEnc("toGrpcValue", value, b.setBoolValue(v).build());
    if (value instanceof Integer v)
      return dbgEnc("toGrpcValue", value, b.setInt32Value(v).build());
    if (value instanceof Short v)
      return dbgEnc("toGrpcValue", value, b.setInt32Value(v).build());
    if (value instanceof Byte v)
      return dbgEnc("toGrpcValue", value, b.setInt32Value(v).build());
    if (value instanceof Long v)
      return dbgEnc("toGrpcValue", value, b.setInt64Value(v).build());
    if (value instanceof Float v)
      return dbgEnc("toGrpcValue", value, b.setFloatValue(v).build());
    if (value instanceof Double v)
      return dbgEnc("toGrpcValue", value, b.setDoubleValue(v).build());
    if (value instanceof CharSequence v)
      return dbgEnc("toGrpcValue", value, b.setStringValue(v.toString()).build());
    if (value instanceof byte[] v)
      return dbgEnc("toGrpcValue", value, b.setBytesValue(ByteString.copyFrom(v)).build());

    // Issue #9969: the encoder the server shares, so a ZonedDateTime keeps its zone and an OffsetTime/LocalTime travels typed
    // instead of as an untyped string.
    final GrpcValue temporal = GrpcTemporalCodec.encode(value);
    if (temporal != null)
      return dbgEnc("toGrpcValue", value, temporal);

    if (value instanceof RID rid) {
      return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder()
          .setLinkValue(GrpcLink.newBuilder().setRid(rid.toString()).build()).setLogicalType("rid")
          .build());
    }

    // A record that has an identity (a persistent document, vertex or edge set as a value) is a link, as the embedded engine
    // stores it. Before this branch it fell through every other one to the String.valueOf() fallback below and was stored as
    // its toString(), "#1:0@Doc[name=target]" (issue #12197). A document without identity is an embedded one (next branch).
    if (value instanceof Identifiable identifiable && identifiable.getIdentity() != null) {
      return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder()
          .setLinkValue(GrpcLink.newBuilder().setRid(identifiable.getIdentity().toString()).build()).setLogicalType("rid")
          .build());
    }

    if (value instanceof BigDecimal v) {
      return dbgEnc("toGrpcValue", value,
          GrpcValue.newBuilder().setDecimalValue(toGrpcDecimal(v)).setLogicalType("decimal").build());
    }

    if (value instanceof Document edoc && (edoc.getIdentity() == null)) {
      GrpcEmbedded.Builder eb = GrpcEmbedded.newBuilder();
      if (edoc.getType() != null)
        eb.setType(edoc.getType().getName());
      for (String k : edoc.getPropertyNames()) {
        eb.putFields(k, toGrpcValue(edoc.get(k), packedArrays));
      }
      return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder().setEmbeddedValue(eb.build()).build());
    }

    if (value instanceof Map<?, ?> m) {
      GrpcMap.Builder mb = GrpcMap.newBuilder();
      for (var e : m.entrySet()) {
        mb.putEntries(String.valueOf(e.getKey()), toGrpcValue(e.getValue(), packedArrays));
      }
      return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder().setMapValue(mb.build()).build());
    }

    if (value instanceof Collection<?> c) {
      GrpcList.Builder lb = GrpcList.newBuilder();
      for (Object e : c)
        lb.addValues(toGrpcValue(e, packedArrays));
      return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder().setListValue(lb.build()).build());
    }

    // A float[] / double[] (a vector) travels packed to a server that decodes it, one run of 4 or 8 bytes per element, and
    // decodes to the same array (issue #11714). An older server would read the packed kind as a null: it gets the list.
    if (packedArrays && value instanceof float[] v)
      return dbgEnc("toGrpcValue", value, GrpcPackedArrays.encode(v));
    if (packedArrays && value instanceof double[] v)
      return dbgEnc("toGrpcValue", value, GrpcPackedArrays.encode(v));

    // Java arrays (int[], long[], Object[], and float[]/double[] for an older server) are not Collections, so without this
    // branch they would fall through to the String.valueOf(...) fallback below and corrupt the value (e.g. "[F@6d03e736").
    // byte[] keeps its dedicated BYTES branch above.
    if (value.getClass().isArray()) {
      GrpcList.Builder lb = GrpcList.newBuilder();
      final int len = Array.getLength(value);
      for (int i = 0; i < len; i++)
        lb.addValues(toGrpcValue(Array.get(value, i), packedArrays));
      return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder().setListValue(lb.build()).build());
    }

    return dbgEnc("toGrpcValue", value, GrpcValue.newBuilder().setStringValue(String.valueOf(value)).build());
  }

  /** {@link #fromGrpcValue(GrpcValue, BasicDatabase)} with no database: a link decodes as a plain {@link RID}. */
  public static Object fromGrpcValue(final GrpcValue v) {
    return fromGrpcValue(v, null);
  }

  /**
   * Decodes a value, binding every link it holds (a single one, and the items of a list, a map or an embedded value) to
   * {@code database}, so that {@code rid.asDocument()} resolves against it on any thread, as it does for a link the embedded API
   * answers (issue #12603). A plain RID, with no database to bind, looks for one active on the calling thread, which an application
   * that only uses a remote client never has.
   *
   * @param database the database the links are bound to, or null for plain {@link RID}s
   */
  public static Object fromGrpcValue(final GrpcValue v, final BasicDatabase database) {

    if (v == null)
      return dbgDec("fromGrpcValue", v, null);

    switch (v.getKindCase()) {
    case BOOL_VALUE:
      return dbgDec("fromGrpcValue", v, v.getBoolValue());
    case INT32_VALUE:
      return dbgDec("fromGrpcValue", v, v.getInt32Value());
    case INT64_VALUE:
      return dbgDec("fromGrpcValue", v, v.getInt64Value());
    case FLOAT_VALUE:
      return dbgDec("fromGrpcValue", v, v.getFloatValue());
    case DOUBLE_VALUE:
      return dbgDec("fromGrpcValue", v, v.getDoubleValue());
    case STRING_VALUE:
      // Issue #9969: a zoned datetime or a time of day travels as text tagged with its logical type
      return dbgDec("fromGrpcValue", v, GrpcTemporalCodec.decodeString(v.getStringValue(), v.getLogicalType()));
    case BYTES_VALUE:

      if ("json".equalsIgnoreCase(v.getLogicalType())) {
        String json = v.getBytesValue().toStringUtf8();

        //System.out.println("JSON: " + json);

        @SuppressWarnings("unchecked")
        Map<String, Object> map = GSON.fromJson(json, Map.class);

        return dbgDec("fromGrpcValue", v, map);
      }
      return dbgDec("fromGrpcValue", v, v.getBytesValue().toByteArray());

    case TIMESTAMP_VALUE: {
      // Issue #5045: reconstruct the temporal type from the logical_type tag the server sets,
      // symmetrically with the encode side (UTC-anchored), instead of collapsing every Timestamp
      // to a bare Long epoch-millis - which lost sub-millisecond precision (DATETIME_MICROS/NANOS)
      // and the temporal type identity, and forced consumers to re-apply a timezone (off-by-one risk).
      // The UTC-anchored temporal encoding (epochDay * 86400 for "date"; toInstant(UTC) for
      // "datetime") is GrpcTemporalCodec.encode, which both ends share (issue #9969).
      final Timestamp ts = v.getTimestampValue();
      final String logical = v.getLogicalType();
      if (GrpcTemporalCodec.DATE.equalsIgnoreCase(logical))
        // Encode: epochDay * 86400 seconds. Inverse recovers the exact LocalDate at UTC.
        return dbgDec("fromGrpcValue", v, LocalDate.ofEpochDay(Math.floorDiv(ts.getSeconds(), 86_400L)));
      if (GrpcTemporalCodec.DATETIME.equalsIgnoreCase(logical))
        // Encode: LocalDateTime/Instant.toInstant(UTC). Inverse preserves micros/nanos at UTC.
        return dbgDec("fromGrpcValue", v, LocalDateTime.ofEpochSecond(ts.getSeconds(), ts.getNanos(), ZoneOffset.UTC));
      // No logical_type: keep the legacy epoch-millis Long behavior (backward compatible).
      return dbgDec("fromGrpcValue", v, tsToMillis(ts));
    }
    case LIST_VALUE: {
      final List<GrpcValue> values = v.getListValue().getValuesList();
      // Issue #12189: a primitive numeric array the server tagged is the array again, as the embedded API returns it. Decoded
      // straight from the wire values: no list of boxed numbers is built first
      final Object array = GrpcArrayCodec.toArray(values, v.getLogicalType());
      if (array != null)
        return dbgDec("fromGrpcValue", v, array);

      var out = new ArrayList<>(values.size());
      for (GrpcValue e : values)
        out.add(fromGrpcValue(e, database));
      return dbgDec("fromGrpcValue", v, out);
    }
    case FLOAT_ARRAY_VALUE:
      return dbgDec("fromGrpcValue", v, GrpcPackedArrays.toFloats(v.getFloatArrayValue()));
    case DOUBLE_ARRAY_VALUE:
      return dbgDec("fromGrpcValue", v, GrpcPackedArrays.toDoubles(v.getDoubleArrayValue()));
    case MAP_VALUE: {
      var out = new LinkedHashMap<String, Object>();
      v.getMapValue().getEntriesMap().forEach((k, vv) -> out.put(k, fromGrpcValue(vv, database)));
      return dbgDec("fromGrpcValue", v, out);
    }
    case EMBEDDED_VALUE: {
      var out = new LinkedHashMap<String, Object>();
      v.getEmbeddedValue().getFieldsMap().forEach((k, vv) -> out.put(k, fromGrpcValue(vv, database)));
      // v.getEmbeddedValue().getType() is available if you want to instantiate a
      // typed DTO
      return dbgDec("fromGrpcValue", v, out);
    }
    case LINK_VALUE:
      // A RID, as the embedded engine answers a link and the HTTP driver answers a LINK column: the rid TEXT read a link back
      // as a String, so (Identifiable) doc.get(name) failed and a re-save wrote it back as a string (issue #12195).
      // Bound to the driver's database when the caller has one (issue #12603), as the HTTP driver binds its links. The rid text
      // is always RID.toString() of the server, so a malformed one is a server bug and fails here instead of reading back as text.
      return dbgDec("fromGrpcValue", v, RID.create(database, v.getLinkValue().getRid()));
    case DECIMAL_VALUE: {
      var d = v.getDecimalValue();
      return dbgDec("fromGrpcValue", v, toBigDecimal(d));
    }
    case KIND_NOT_SET:
      return dbgDec("fromGrpcValue", v, null);
    }

    return dbgDec("fromGrpcValue", v, null);
  }

  static long tsToMillis(Timestamp ts) {
    return ts.getSeconds() * 1000L + ts.getNanos() / 1_000_000L;
  }

  /**
   * Encode a {@link BigDecimal} into a {@link GrpcDecimal} without loss. The unscaled value is stored
   * in the {@code unscaled} sint64 field when it fits in 63 bits; otherwise it is stored losslessly in
   * the {@code unscaled_bytes} field (big-endian two's-complement), preserving exact precision and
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
    final BigInteger unscaled = d.getUnscaledBytes().isEmpty()
        ? BigInteger.valueOf(d.getUnscaled())
        : new BigInteger(d.getUnscaledBytes().toByteArray());
    return new BigDecimal(unscaled, d.getScale());
  }
}
