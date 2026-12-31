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
package com.arcadedb.serializer;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Property;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.DateUtils;
import org.locationtech.spatial4j.shape.Shape;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.logging.Level;

public class BinaryTypes {
  public final static byte TYPE_NULL              = 0;
  public final static byte TYPE_STRING            = 1;
  public final static byte TYPE_BYTE              = 2;
  public final static byte TYPE_SHORT             = 3;
  public final static byte TYPE_INT               = 4;
  public final static byte TYPE_LONG              = 5;
  public final static byte TYPE_FLOAT             = 6;
  public final static byte TYPE_DOUBLE            = 7;
  public final static byte TYPE_DATE              = 8;
  public final static byte TYPE_DATETIME          = 9;
  public final static byte TYPE_DECIMAL           = 10;
  public final static byte TYPE_BOOLEAN           = 11;
  public final static byte TYPE_BINARY            = 12;
  public final static byte TYPE_COMPRESSED_RID    = 13;
  public final static byte TYPE_RID               = 14;
  public final static byte TYPE_UUID              = 15;
  public final static byte TYPE_LIST              = 16;
  public final static byte TYPE_MAP               = 17;
  public final static byte TYPE_COMPRESSED_STRING = 18;
  public final static byte TYPE_EMBEDDED          = 19;
  public final static byte TYPE_DATETIME_MICROS   = 20; // @SINCE 23.1.1
  public final static byte TYPE_DATETIME_NANOS    = 21; // @SINCE 23.1.1
  public final static byte TYPE_DATETIME_SECOND   = 22; // @SINCE 23.1.1
  public final static byte TYPE_ARRAY_OF_SHORTS   = 23; // @SINCE 23.6.1
  public final static byte TYPE_ARRAY_OF_INTEGERS = 24; // @SINCE 23.6.1
  public final static byte TYPE_ARRAY_OF_LONGS    = 25; // @SINCE 23.6.1
  public final static byte TYPE_ARRAY_OF_FLOATS   = 26; // @SINCE 23.6.1
  public final static byte TYPE_ARRAY_OF_DOUBLES  = 27; // @SINCE 23.6.1
  public final static byte TYPE_COMPRESSED_GEOMETRY = 28; // @SINCE 26.2.1 - Binary geometry storage (Point, Circle, Rectangle, etc.)
  public final static byte TYPE_EXTERNAL                 = 29; // @SINCE 26.5.1 - Property value stored uncompressed in a paired external bucket. Followed by [bucketIdVarint][positionVarint] and, since 27.1.1, by [EXTERNAL_FINGERPRINT_MARKER][8-byte fingerprint of the blob], which older versions skip (#15897).
  public final static byte EXTERNAL_FINGERPRINT_MARKER   = -1; // @SINCE 27.1.1 - Not a type, and never to be one: after the pointer of an EXTERNAL value comes the type byte of the next property, or the end of the record, unless the fingerprint is there.
  public final static byte TYPE_EXTERNAL_COMPRESSED_FAST = 30; // @SINCE 26.5.1 - Same as TYPE_EXTERNAL but the value bytes in the external blob are LZ4-fast-compressed; the type byte is the dispatcher (no per-blob algo marker needed).
  public final static byte TYPE_OFFSET_TIME              = 32; // @SINCE 26.10.2 - OffsetTime: nanoOfDay, offsetSeconds (Cypher time())
  public final static byte TYPE_LOCAL_TIME               = 33; // @SINCE 26.10.2 - LocalTime: nanoOfDay (Cypher localtime())
  public final static byte TYPE_ZONED_DATETIME           = 34; // @SINCE 26.10.2 - ZonedDateTime: epochSecond, nano, zone (Cypher datetime())
  public final static byte TYPE_DURATION                 = 35; // @SINCE 26.10.2 - months, days, seconds, nanos (Cypher duration())
  // @SINCE 26.11.1 - float[] / double[] as the element count (unsigned varint) then the raw little-endian IEEE-754 elements,
  // 4 / 8 bytes each. TYPE_ARRAY_OF_FLOATS/DOUBLES varint-encode each element's BIT PATTERN, which for any ordinary non-zero
  // value is a large integer: 5 bytes per float and 9-10 per double, plus one varint decode per element on every read
  // (issue #10856). Those two are still read, so existing records need no migration; an update rewrites a value in this form.
  public final static byte TYPE_ARRAY_OF_FLOATS_FIXED    = 36;
  public final static byte TYPE_ARRAY_OF_DOUBLES_FIXED   = 37;
  // @SINCE 26.12.1 - LocalDateTime as epochSecond (signed varint), nano (unsigned varint): a value with a nanosecond digit outside
  // 1677-09-21..2262-04-11, which a TYPE_DATETIME_NANOS count cannot hold, on a property nothing declares (issue #12296). Every
  // other undeclared LocalDateTime keeps the TYPE_DATETIME* of its precision, so an older build only meets this byte for a value
  // it could not store at all.
  public final static byte TYPE_LOCAL_DATETIME           = 38;
  public final static byte TYPE_EXTERNAL_COMPRESSED_MAX  = 31; // @SINCE 26.5.1 - Same as TYPE_EXTERNAL_COMPRESSED_FAST but compressed with LZ4 HC (high compression, ~10pp smaller output, 8-20x slower compress; decompression is identical to FAST since LZ4 HC uses the same format).

  // Geometry subtypes for TYPE_COMPRESSED_GEOMETRY
  public final static byte GEOMETRY_SUBTYPE_POINT     = 1; // Point: x(double), y(double)
  public final static byte GEOMETRY_SUBTYPE_CIRCLE    = 2; // Circle: x(double), y(double), radius(double)
  public final static byte GEOMETRY_SUBTYPE_RECTANGLE = 3; // Rectangle: minX, minY, maxX, maxY (4 doubles)
  public final static byte GEOMETRY_SUBTYPE_LINESTRING = 4; // LineString: numPoints(int), [x,y]* (n*2 doubles)
  public final static byte GEOMETRY_SUBTYPE_POLYGON   = 5; // Polygon: numPoints(int), [x,y]* (n*2 doubles)

  /**
   * Maps the binary type an index key column DECLARES (what the schema says, what the index reports outward and what
   * a caller's key is narrowed to) to the binary type the index actually writes on its pages.
   * <p>
   * The only remapping is {@link #TYPE_RID} - the encoding of {@code Type.LINK}, and therefore of an edge type's
   * {@code @out}/{@code @in} endpoints - to {@link #TYPE_COMPRESSED_RID}: the fixed {@code putInt(bucketId)} +
   * {@code putLong(position)} form costs 12 bytes per column against the 2-7 of the varint form that indexes already
   * use for every entry <i>value</i>. Both encodings are deterministic and injective, and both deserialize to the
   * same {@code RID}, so neither hashing (HASH, #5677) nor ordered comparison (LSM, #5703) is affected.
   */
  public static byte getIndexStorageType(final byte declaredType) {
    return declaredType == TYPE_RID ? TYPE_COMPRESSED_RID : declaredType;
  }

  /**
   * Inverse of {@link #getIndexStorageType(byte)}, for reading back a storage type an index persisted. The mapping is
   * unambiguous because no {@code Type} declares {@link #TYPE_COMPRESSED_RID}, so that byte can only mean "a LINK
   * column stored compressed".
   */
  public static byte getIndexDeclaredType(final byte storageType) {
    return storageType == TYPE_COMPRESSED_RID ? TYPE_RID : storageType;
  }

  /**
   * The binary type a {@code java.util.Date}/{@code Calendar} is stored as: the one the schema declares when the
   * column is temporal, {@code fallback} otherwise.
   * <p>
   * The temporal test is not ceremony. A {@code Date} can legitimately sit in a column declared STRING (a
   * lenient set that has not been coerced yet) or in one with no declaration at all, and answering that column's
   * binary type would hand {@code serializeValue} a value it cannot write. The four {@code java.time} branches
   * above take that risk because their values cannot arrive on a non-temporal column by the same route; this one
   * is reached for every {@code Date} in the system, so it checks (issue #7638).
   *
   * @param propertyType the schema declaration for the property being written, or null when it has none
   * @param fallback     the type to use when the schema says nothing temporal
   */
  private static byte temporalTypeFromSchema(final Property propertyType, final byte fallback) {
    if (propertyType == null)
      return fallback;
    return switch (propertyType.getType()) {
      case DATE, DATETIME, DATETIME_SECOND, DATETIME_MICROS, DATETIME_NANOS -> propertyType.getType().getBinaryType();
      default -> fallback;
    };
  }

  /**
   * What a {@link Result} coming from a query is stored as: the record it wraps - {@link #TYPE_RID} when it has an identity,
   * {@link #TYPE_EMBEDDED} when it is an element nobody has saved - or, for a row that is not a record, its map
   * ({@link #TYPE_MAP}). It is the single definition of that rule: {@link #getTypeFromValue} picks the label from it and
   * {@code BinarySerializer.serializeValue} hands the same value to the label's branch, so a branch always receives the
   * thing it expects and a new label cannot forget to unwrap (issues #10264, #10607).
   *
   * @return a {@link Document} for an element, the row's map otherwise
   */
  public static Object unwrapResult(final Result result) {
    return result.isElement() ? result.getElement().get() : result.toMap();
  }

  /**
   * The binary type of a LocalDateTime on a property nothing declares: the TYPE_DATETIME* of the value's own precision, or
   * {@link #TYPE_LOCAL_DATETIME} for a value with a nanosecond digit a nanosecond count cannot hold, which could not be stored at
   * all before (issue #12296). The bound is conservative by one second at each end, where the exact form is used as well.
   */
  private static byte undeclaredLocalDateTimeType(final LocalDateTime time) {
    final ChronoUnit precision = DateUtils.getPrecision(time.getNano());
    if (precision == ChronoUnit.NANOS) {
      final long epochSecond = time.toEpochSecond(ZoneOffset.UTC);
      if (epochSecond <= Long.MIN_VALUE / 1_000_000_000L || epochSecond >= Long.MAX_VALUE / 1_000_000_000L)
        return TYPE_LOCAL_DATETIME;
    }
    return DateUtils.getBestBinaryTypeForPrecision(precision);
  }

  /**
   * Returns the binary type the serializer stores {@code value} as, or -1 when it cannot store it, after logging a warning.
   */
  public static byte getTypeFromValue(final Object value, final Property propertyType) {
    final byte type = getTypeFromValueOrUnknown(value, propertyType);
    if (type == -1)
      LogManager.instance()
          .log(BinaryTypes.class, Level.WARNING, "Cannot serialize value '%s' of type %s. The value will be ignored", value,
              value.getClass());
    return type;
  }

  /**
   * Tells whether the record serializer can store {@code value} as a property, a list element or a map key or value. A value it
   * cannot store is written as null (list element, map value) or dropped (property, map key), so anything that must agree with
   * the stored record, an index over a collection for instance (issue #14855), asks this. Logs nothing, and answers a number
   * without parsing its text.
   */
  public static boolean isStorable(final Object value) {
    // ORDERED BY THE MOST COMMON FIRST. EVERY NUMBER IS STORED (THE GENERIC BRANCH PICKS INT, LONG OR DOUBLE FROM ITS TEXT)
    if (value == null || value instanceof String || value instanceof Number || value instanceof RID)
      return true;
    return getTypeFromValueOrUnknown(value, null) != -1;
  }

  /**
   * Returns {@code value} as the record serializer stores it, at any depth: {@code null} for a value it cannot store, and a
   * collection, an object array or a map whose elements, keys or values it cannot store with them replaced as it replaces them
   * (a list element or a map value becomes {@code null}, a map entry whose key it cannot store is dropped). An index keys this,
   * so its key is the one a reload of the record yields (issues #14855, #15391). An embedded document is returned as it is: its
   * own properties are not part of a key. A collection, array or map that holds nothing to replace is returned as the same
   * instance, so the ordinary key costs one walk and no allocation; only one that does is copied (as an {@link ArrayList} or a
   * {@link LinkedHashMap}, the shapes a reload answers).
   */
  public static Object asStored(final Object value) {
    if (value == null || value instanceof String || value instanceof Number || value instanceof RID)
      return value;
    if (value instanceof Collection<?> collection)
      return asStoredList(collection, collection.size(), value);
    if (value instanceof Object[] array)
      return asStoredList(Arrays.asList(array), array.length, value);
    if (value instanceof Map<?, ?> map)
      return asStoredMap(map);
    return getTypeFromValueOrUnknown(value, null) != -1 ? value : null;
  }

  private static Object asStoredList(final Collection<?> elements, final int size, final Object original) {
    // IDENTITY, NOT EQUALITY: asStored() ANSWERS THE SAME INSTANCE WHEN NOTHING NEEDS REPLACING
    int changedAt = -1;
    int index = 0;
    for (final Object element : elements) {
      if (asStored(element) != element) {
        changedAt = index;
        break;
      }
      ++index;
    }
    if (changedAt < 0)
      return original;

    final List<Object> copy = new ArrayList<>(size);
    index = 0;
    for (final Object element : elements)
      copy.add(index++ < changedAt ? element : asStored(element));
    return copy;
  }

  private static Object asStoredMap(final Map<?, ?> map) {
    boolean changed = false;
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      final Object key = entry.getKey();
      final Object value = entry.getValue();
      if (!isStorable(key) || asStored(key) != key || asStored(value) != value) {
        changed = true;
        break;
      }
    }
    if (!changed)
      return map;

    final Map<Object, Object> copy = new LinkedHashMap<>(map.size());
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      final Object key = entry.getKey();
      if (isStorable(key))
        copy.put(asStored(key), asStored(entry.getValue()));
    }
    return copy;
  }

  /**
   * Same as {@link #getTypeFromValue(Object, Property)} without the warning: -1 for a value the serializer cannot store, for a
   * caller that logs the case with its own context (a list element, a map key or value) or only needs the answer.
   */
  public static byte getTypeFromValueOrUnknown(final Object value, final Property propertyType) {
    final byte type;

    // ORDERED BY THE MOST COMMON FIRST
    if (value == null)
      type = TYPE_NULL;
    else if (value instanceof String)
      type = TYPE_STRING;
    else if (value instanceof Integer)
      type = TYPE_INT;
    else if (value instanceof Long)
      type = TYPE_LONG;
    else if (value instanceof RID)
      type = TYPE_COMPRESSED_RID;
    else if (value instanceof Byte)
      type = TYPE_BYTE;
    else if (value instanceof Short)
      type = TYPE_SHORT;
    else if (value instanceof Float)
      type = TYPE_FLOAT;
    else if (value instanceof Double)
      type = TYPE_DOUBLE;
    else if (value instanceof LocalDateTime time) {
      if (propertyType != null)
        type = propertyType.getType().getBinaryType();
      else
        type = undeclaredLocalDateTimeType(time);
    } else if (value instanceof ZonedDateTime) {
      // THE ZONE IS PART OF THE VALUE (Cypher datetime()): KEEP IT UNLESS THE SCHEMA ASKED FOR AN INSTANT
      if (propertyType != null)
        type = propertyType.getType().getBinaryType();
      else
        type = TYPE_ZONED_DATETIME;
    } else if (value instanceof OffsetTime)
      type = propertyType != null ? propertyType.getType().getBinaryType() : TYPE_OFFSET_TIME;
    else if (value instanceof LocalTime)
      type = propertyType != null ? propertyType.getType().getBinaryType() : TYPE_LOCAL_TIME;
    else if (value instanceof CypherDuration || value instanceof Duration || value instanceof Period)
      // A java.time.Duration (what SQL date - date answers) or Period is the duration a declared DURATION property converts it to:
      // it used to fall to the unknown branch below, so the property was left out of the record and a list or map element became
      // null (issue #13935). BinarySerializer converts it to the CypherDuration it writes
      type = propertyType != null ? propertyType.getType().getBinaryType() : TYPE_DURATION;
    else if (value instanceof OffsetDateTime time) {
      if (propertyType != null)
        type = propertyType.getType().getBinaryType();
      else
        type = DateUtils.getBestBinaryTypeForPrecision(DateUtils.getPrecision(time.getNano()));
    } else if (value instanceof Instant instant) {
      if (propertyType != null)
        type = propertyType.getType().getBinaryType();
      else
        type = DateUtils.getBestBinaryTypeForPrecision(DateUtils.getPrecision(instant.getNano()));
    } else if (value instanceof LocalDate)
      type = TYPE_DATE;
    else if (value instanceof Calendar || value instanceof Date)
      // A java.util.Date (or Calendar) CANNOT SAY ON ITS OWN WHETHER IT IS A DATE OR A DATETIME, so the schema is
      // asked exactly as it is for the four java.time branches above, and DATETIME is the answer only when nothing
      // declared otherwise. Ignoring the declaration here is what made arcadedb.dateImplementation=java.util.Date
      // unusable: the write path coerces a value into a DATE column's configured Java class (see
      // Type.getJavaImplementation), so under that setting EVERY value written to a DATE column arrived here as a
      // java.util.Date and was stored as a DATETIME - epoch millis under a DATE declaration. The column then read
      // back as the dateTimeImplementation (a LocalDateTime by default), so the configured dateImplementation was
      // never honoured on read and the value carried a spurious time of day out to JSON (issue #7638)
      type = temporalTypeFromSchema(propertyType, TYPE_DATETIME);
    else if (value instanceof BigDecimal)
      type = TYPE_DECIMAL;
    else if (value instanceof Boolean)
      type = TYPE_BOOLEAN;
    else if (value instanceof byte[])
      type = TYPE_BINARY;
    else if (value instanceof UUID)
      type = TYPE_UUID;
    else if (value instanceof Map || value instanceof JSONObject)
      type = TYPE_MAP;
    else if (value instanceof Document document)
      type = document.getIdentity() != null ? TYPE_RID : TYPE_EMBEDDED;
    else if (value instanceof Result result) {
      // COMING FROM A QUERY: THE LABEL IS THE ONE OF WHAT unwrapResult() HANDS TO THE SERIALIZER, SO THE TWO CANNOT DISAGREE
      final Object unwrapped = unwrapResult(result);
      type = unwrapped instanceof Document document ? document.getIdentity() != null ? TYPE_RID : TYPE_EMBEDDED : TYPE_MAP;
    } else if (value.getClass().isArray()) {
      // DECIDE THE BINARY TYPE FROM THE ARRAY'S DECLARED COMPONENT TYPE, NOT FROM ITS FIRST ELEMENT: SNIFFING THE
      // FIRST ELEMENT MADE AN EMPTY PRIMITIVE ARRAY (WHOSE "FIRST ELEMENT" IS null) FALL BACK TO TYPE_LIST, SO THE
      // SAME PROPERTY'S RUNTIME TYPE DEPENDED ON WHETHER IT HAPPENED TO BE EMPTY (ISSUE #6464). THE COMPONENT TYPE
      // ALSO COVERS A BOXED WRAPPER ARRAY (Short[]/Integer[]/Long[]/Float[]/Double[]) SUPPLIED FOR A DECLARED
      // ARRAY_OF_* PROPERTY, WHICH WAS PREVIOUSLY ALWAYS DOWNGRADED TO TYPE_LIST REGARDLESS OF CONTENT.
      //
      // A WRAPPER ARRAY CAN HOLD A null ELEMENT (A PRIMITIVE ARRAY CANNOT), AND BinarySerializer's
      // TYPE_ARRAY_OF_* BRANCHES UNBOX EACH ELEMENT WITH AN ENHANCED FOR-LOOP, WHICH WOULD THROW AN UNCAUGHT NPE ON
      // A null ENTRY. FALL BACK TO TYPE_LIST WHEN A WRAPPER ARRAY CONTAINS ANY null ELEMENT: TYPE_LIST SERIALIZES
      // EACH ELEMENT INDIVIDUALLY WITH ITS OWN TYPE_NULL TAG, WHICH IS EXACTLY HOW SUCH AN ARRAY WAS HANDLED
      // BEFORE #6464 AND KEEPS THAT CASE BACKWARD COMPATIBLE.
      final Class<?> componentType = value.getClass().getComponentType();
      if (componentType == short.class)
        type = TYPE_ARRAY_OF_SHORTS;
      else if (componentType == Short.class)
        type = arrayHasNullElement((Object[]) value) ? TYPE_LIST : TYPE_ARRAY_OF_SHORTS;
      else if (componentType == int.class)
        type = TYPE_ARRAY_OF_INTEGERS;
      else if (componentType == Integer.class)
        type = arrayHasNullElement((Object[]) value) ? TYPE_LIST : TYPE_ARRAY_OF_INTEGERS;
      else if (componentType == long.class)
        type = TYPE_ARRAY_OF_LONGS;
      else if (componentType == Long.class)
        type = arrayHasNullElement((Object[]) value) ? TYPE_LIST : TYPE_ARRAY_OF_LONGS;
      else if (componentType == float.class)
        type = TYPE_ARRAY_OF_FLOATS;
      else if (componentType == Float.class)
        type = arrayHasNullElement((Object[]) value) ? TYPE_LIST : TYPE_ARRAY_OF_FLOATS;
      else if (componentType == double.class)
        type = TYPE_ARRAY_OF_DOUBLES;
      else if (componentType == Double.class)
        type = arrayHasNullElement((Object[]) value) ? TYPE_LIST : TYPE_ARRAY_OF_DOUBLES;
      else
        type = TYPE_LIST;

    } else if (value instanceof Iterable)
      type = TYPE_LIST;
    else if (isGeoSpatialShape(value))
      type = TYPE_COMPRESSED_GEOMETRY; // Shapes are serialized as binary geometry
    else if (value instanceof BigInteger bigInteger && bigInteger.bitLength() > 63)
      // OUTSIDE THE LONG RANGE (Long.MIN_VALUE ITSELF HAS bitLength() == 63): A DOUBLE WOULD SILENTLY DROP DIGITS, SO IT IS
      // KEPT EXACT AS A DECIMAL AND READS BACK AS A BigDecimal (ISSUE #9146)
      type = TYPE_DECIMAL;
    else if (value instanceof Number) {
      // GENERIC NUMBER IMPLEMENTATION. THIS HAPPENS WITH JSON NUMBERS
      byte t;

      try {
        Integer.parseInt(value.toString());
        t = TYPE_INT;
      } catch (NumberFormatException e) {
        try {
          Long.parseLong(value.toString());
          t = TYPE_LONG;
        } catch (NumberFormatException e2) {
          Double.parseDouble(value.toString());
          t = TYPE_DOUBLE;
        }
      }
      type = t;
    } else if (value instanceof Character || value instanceof Enum<?>)
      // THE STRING Type.TYPES_BY_USERTYPE MAPS BOTH TO, WRITTEN AS THEIR TEXT (toString(), THE TEXT A DECLARED STRING PROPERTY GETS
      // FROM Type.convert) AND READ BACK AS A String: THEY USED TO FALL TO THE UNKNOWN BRANCH BELOW, SO THE PROPERTY WAS LEFT OUT OF
      // THE RECORD AND A LIST OR MAP ELEMENT BECAME null (ISSUES #12021, #12624)
      type = TYPE_STRING;
    else
      type = -1; // UNKNOWN TYPE

    return type;
  }

  /**
   * Scans a boxed wrapper array (Short[]/Integer[]/Long[]/Float[]/Double[]) for a null element. Used by
   * {@link #getTypeFromValue(Object, Property)} to decide whether the array is safe to classify as one of the
   * TYPE_ARRAY_OF_* binary types, whose serializer unboxes every element and would NPE on a null one.
   */
  private static boolean arrayHasNullElement(final Object[] array) {
    for (final Object element : array)
      if (element == null)
        return true;
    return false;
  }

  public static int getTypeSize(final byte type) {
    return switch (type) {
      case BinaryTypes.TYPE_INT -> Binary.INT_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_SHORT -> Binary.SHORT_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_LONG, BinaryTypes.TYPE_DATETIME, BinaryTypes.TYPE_DATE -> Binary.LONG_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_BYTE -> Binary.BYTE_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_DECIMAL, BinaryTypes.TYPE_FLOAT -> Binary.FLOAT_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_DOUBLE -> Binary.DOUBLE_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_RID -> Binary.INT_SERIALIZED_SIZE + Binary.LONG_SERIALIZED_SIZE;
      case BinaryTypes.TYPE_UUID -> Binary.LONG_SERIALIZED_SIZE + Binary.LONG_SERIALIZED_SIZE;
      // VARIABLE SIZE
      default -> -1;
    };
  }

  public static Class<?> getClassFromType(final byte type) {
    return switch (type) {
      case BinaryTypes.TYPE_STRING, BinaryTypes.TYPE_COMPRESSED_STRING -> String.class;
      case BinaryTypes.TYPE_BOOLEAN -> Boolean.class;
      case BinaryTypes.TYPE_INT -> Integer.class;
      case BinaryTypes.TYPE_SHORT -> Short.class;
      case BinaryTypes.TYPE_LONG -> Long.class;
      case BinaryTypes.TYPE_BYTE -> Byte.class;
      case BinaryTypes.TYPE_DECIMAL -> BigDecimal.class;
      case BinaryTypes.TYPE_FLOAT -> Float.class;
      case BinaryTypes.TYPE_DOUBLE -> Double.class;
      case BinaryTypes.TYPE_DATETIME,
           BinaryTypes.TYPE_DATETIME_SECOND -> GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getValue();
      case BinaryTypes.TYPE_DATETIME_MICROS,
           BinaryTypes.TYPE_DATETIME_NANOS ->
          // a Date and a Calendar have milliseconds only: a record returns the value in another class then
          BinarySerializer.subMillisDateTimeImplementation(GlobalConfiguration.DATE_TIME_IMPLEMENTATION.getValue());
      case BinaryTypes.TYPE_DATE -> GlobalConfiguration.DATE_IMPLEMENTATION.getValue();
      case BinaryTypes.TYPE_OFFSET_TIME -> OffsetTime.class;
      case BinaryTypes.TYPE_LOCAL_TIME -> LocalTime.class;
      case BinaryTypes.TYPE_ZONED_DATETIME -> ZonedDateTime.class;
      case BinaryTypes.TYPE_DURATION -> CypherDuration.class;
      case BinaryTypes.TYPE_LOCAL_DATETIME -> LocalDateTime.class;
      case BinaryTypes.TYPE_RID, BinaryTypes.TYPE_UUID -> RID.class;
      case BinaryTypes.TYPE_EMBEDDED -> Document.class;
      case BinaryTypes.TYPE_ARRAY_OF_SHORTS -> short[].class;
      case BinaryTypes.TYPE_ARRAY_OF_INTEGERS -> int[].class;
      case BinaryTypes.TYPE_ARRAY_OF_LONGS -> long[].class;
      case BinaryTypes.TYPE_ARRAY_OF_FLOATS, BinaryTypes.TYPE_ARRAY_OF_FLOATS_FIXED -> float[].class;
      case BinaryTypes.TYPE_ARRAY_OF_DOUBLES, BinaryTypes.TYPE_ARRAY_OF_DOUBLES_FIXED -> double[].class;
      case BinaryTypes.TYPE_COMPRESSED_GEOMETRY -> Shape.class;
      case BinaryTypes.TYPE_BINARY -> byte[].class;
      // UNKNOWN
      default -> null;
    };
  }

  /**
   * Checks if the value is a geospatial Shape from spatial4j library.
   * Direct instanceof check (no reflection) - spatial4j is Apache 2.0 licensed.
   */
  public static boolean isGeoSpatialShape(final Object value) {
    return value instanceof Shape;
  }
}
