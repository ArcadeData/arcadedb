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
package com.arcadedb.schema;

import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.ImmutableEmbeddedDocument;
import com.arcadedb.database.MutableEmbeddedDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ValueOutOfRangeException;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.CypherTime;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.serializer.BinaryTypes;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.NonFiniteNumbers;
import com.arcadedb.utility.DateUtils;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.NumberUtils;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.ParsePosition;
import java.text.SimpleDateFormat;
import java.time.*;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

/**
 * Generic representation of a type.<br>
 * allowAssignmentFrom accepts any class, but Array.class means that the type accepts generic Arrays.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public enum Type {
  BOOLEAN("Boolean", 0, BinaryTypes.TYPE_BOOLEAN, Boolean.class, new Class<?>[] { Number.class }),

  INTEGER("Integer", 1, BinaryTypes.TYPE_INT, Integer.class, new Class<?>[] { Number.class }),

  SHORT("Short", 2, BinaryTypes.TYPE_SHORT, Short.class, new Class<?>[] { Number.class }),

  LONG("Long", 3, BinaryTypes.TYPE_LONG, Long.class, new Class<?>[] { Number.class, }),

  FLOAT("Float", 4, BinaryTypes.TYPE_FLOAT, Float.class, new Class<?>[] { Number.class }),

  DOUBLE("Double", 5, BinaryTypes.TYPE_DOUBLE, Double.class, new Class<?>[] { Number.class }),

  DATETIME("Datetime", 6, BinaryTypes.TYPE_DATETIME, Date.class,
      new Class<?>[] { Date.class, LocalDateTime.class, ZonedDateTime.class, OffsetDateTime.class, Instant.class, Number.class }),

  STRING("String", 7, BinaryTypes.TYPE_STRING, String.class, new Class<?>[] { Enum.class }),

  BINARY("Binary", 8, BinaryTypes.TYPE_BINARY, byte[].class, new Class<?>[] { byte[].class }),

  LIST("List", 9, BinaryTypes.TYPE_LIST, List.class, new Class<?>[] { List.class, MultiIterator.class }),

  MAP("Map", 10, BinaryTypes.TYPE_MAP, Map.class, new Class<?>[] { Map.class }),

  LINK("Link", 11, BinaryTypes.TYPE_RID, Identifiable.class, new Class<?>[] { Identifiable.class, RID.class }),

  BYTE("Byte", 12, BinaryTypes.TYPE_BYTE, Byte.class, new Class<?>[] { Number.class }),

  DATE("Date", 13, BinaryTypes.TYPE_DATE, Date.class, new Class<?>[] { LocalDate.class, Number.class }),

  DECIMAL("Decimal", 14, BinaryTypes.TYPE_DECIMAL, BigDecimal.class, new Class<?>[] { BigDecimal.class, Number.class }),

  EMBEDDED("Embedded", 15, BinaryTypes.TYPE_EMBEDDED, Document.class,
      new Class<?>[] { EmbeddedDocument.class, ImmutableEmbeddedDocument.class, MutableEmbeddedDocument.class }),

  DATETIME_MICROS("Datetime_micros", 16, BinaryTypes.TYPE_DATETIME_MICROS, LocalDateTime.class,
      new Class<?>[] { Date.class, LocalDateTime.class, ZonedDateTime.class, OffsetDateTime.class, Instant.class, Number.class }),

  DATETIME_NANOS("Datetime_nanos", 17, BinaryTypes.TYPE_DATETIME_NANOS, LocalDateTime.class,
      new Class<?>[] { Date.class, LocalDateTime.class, ZonedDateTime.class, OffsetDateTime.class, Instant.class, Number.class }),

  DATETIME_SECOND("Datetime_second", 18, BinaryTypes.TYPE_DATETIME_SECOND, LocalDateTime.class,
      new Class<?>[] { Date.class, LocalDateTime.class, ZonedDateTime.class, OffsetDateTime.class, Instant.class, Number.class }),

  ARRAY_OF_SHORTS("Short[]", 19, BinaryTypes.TYPE_ARRAY_OF_SHORTS, short[].class, new Class<?>[] { short[].class, Short[].class }),

  ARRAY_OF_INTEGERS("Integer[]", 20, BinaryTypes.TYPE_ARRAY_OF_INTEGERS, int[].class,
      new Class<?>[] { int[].class, Integer[].class }),

  ARRAY_OF_LONGS("Long[]", 21, BinaryTypes.TYPE_ARRAY_OF_LONGS, long[].class, new Class<?>[] { long[].class, Long[].class }),

  ARRAY_OF_FLOATS("Float[]", 22, BinaryTypes.TYPE_ARRAY_OF_FLOATS, float[].class, new Class<?>[] { float[].class, Float[].class }),

  ARRAY_OF_DOUBLES("Double[]", 23, BinaryTypes.TYPE_ARRAY_OF_DOUBLES, double[].class,
      new Class<?>[] { double[].class, Double[].class }),

  OFFSET_TIME("Offset_time", 24, BinaryTypes.TYPE_OFFSET_TIME, OffsetTime.class, new Class<?>[] { OffsetTime.class }),

  LOCAL_TIME("Local_time", 25, BinaryTypes.TYPE_LOCAL_TIME, LocalTime.class, new Class<?>[] { LocalTime.class }),

  ZONED_DATETIME("Zoned_datetime", 26, BinaryTypes.TYPE_ZONED_DATETIME, ZonedDateTime.class,
      new Class<?>[] { ZonedDateTime.class, OffsetDateTime.class }),

  DURATION("Duration", 27, BinaryTypes.TYPE_DURATION, CypherDuration.class, new Class<?>[] { CypherDuration.class }),
  ;

  /**
   * The three built-in date/time patterns, kept as public API because callers outside the engine format with them.
   * <p>
   * They no longer drive any PARSING. Each write path used to pick one of them by comparing the input string's
   * LENGTH against theirs, which is how a literal one character longer than a pattern - anything with a fractional
   * second - matched nothing and was silently stored as {@code null} (issue #8090). Parsing now goes through
   * {@link com.arcadedb.utility.DateUtils#parseDateTime}, whose SQL-timestamp format subsumes all three, so adding
   * a constant here will not widen what the engine accepts.
   */
  public static final  String              DATE_FORMAT_DAYS    = "yyyy-MM-dd";

  public static final  String              DATE_FORMAT_SECONDS = "yyyy-MM-dd HH:mm:ss";
  public static final  String              DATE_FORMAT_MILLIS  = "yyyy-MM-dd HH:mm:ss.SSS";
  private static final BigDecimal LONG_MAX_DECIMAL = BigDecimal.valueOf(Long.MAX_VALUE);
  private static final BigDecimal LONG_MIN_DECIMAL = BigDecimal.valueOf(Long.MIN_VALUE);
  // THE FIRST DECIMALS OUT OF THE LONG RANGE: THE FRACTION IS DISCARDED, SO 9223372036854775807.5 IS Long.MAX_VALUE AND 2^63 IS THE FIRST VALUE BEYOND IT
  private static final BigDecimal LONG_BEYOND_MAX_DECIMAL = LONG_MAX_DECIMAL.add(BigDecimal.ONE);
  private static final BigDecimal LONG_BEYOND_MIN_DECIMAL = LONG_MIN_DECIMAL.subtract(BigDecimal.ONE);
  private static final BigInteger LONG_MAX_INTEGER = BigInteger.valueOf(Long.MAX_VALUE);
  private static final BigInteger LONG_MIN_INTEGER = BigInteger.valueOf(Long.MIN_VALUE);
  // Don't change the order, the type discover get broken if you change the order.
  private static final Type[]              TYPES               = new Type[] { LIST, MAP, LINK, STRING, DATETIME };
  private static final Type[]              TYPES_BY_ID         = new Type[28];
  // Values previously stored in javaTypes
  private static final Map<Class<?>, Type> TYPES_BY_USERTYPE   = new HashMap<Class<?>, Type>();
  private static final Map<String, Type>   TYPES_BY_NAME       = new HashMap<String, Type>();
  /**
   * The largest magnitude at which every {@code float} with an integral value is exactly the shortest decimal that
   * round-trips it: 2^24 itself qualifies, and above it consecutive floats are more than one apart. See
   * {@link #widenFloat}.
   */
  private static final float               EXACT_INTEGRAL_FLOAT = 1 << 24;
  /**
   * The largest magnitude at which every {@code long} is exactly representable as a {@code double}: 2^53 itself
   * qualifies, and above it consecutive doubles are more than one apart, so distinct longs collapse onto the same
   * double. See {@link #isExactAsDouble}.
   */
  private static final long                EXACT_INTEGRAL_DOUBLE = 1L << 53;
  /** 2^63: the end of the {@code long} range, excluded. */
  private static final double              LONG_RANGE_END        = 0x1p63;
  /**
   * Significant digits a double carries: a decimal with no more than this is the double it narrows to, one with more
   * says something no double can (issue #8872, the same bound the SQL parser applies to a suffix-less literal).
   */
  private static final int                 MAX_DOUBLE_DIGITS     = 17;

  static {
    for (final Type type : values()) {
      TYPES_BY_ID[type.id] = type;
      TYPES_BY_NAME.put(type.name.toLowerCase(Locale.ENGLISH), type);
    }

    // This is made by hand because not all types should be add.
    TYPES_BY_USERTYPE.put(Boolean.class, BOOLEAN);
    TYPES_BY_USERTYPE.put(Boolean.TYPE, BOOLEAN);
    TYPES_BY_USERTYPE.put(Integer.TYPE, INTEGER);
    TYPES_BY_USERTYPE.put(Integer.class, INTEGER);
    TYPES_BY_USERTYPE.put(BigInteger.class, INTEGER);
    TYPES_BY_USERTYPE.put(Short.class, SHORT);
    TYPES_BY_USERTYPE.put(Short.TYPE, SHORT);
    TYPES_BY_USERTYPE.put(Long.class, LONG);
    TYPES_BY_USERTYPE.put(Long.TYPE, LONG);
    TYPES_BY_USERTYPE.put(Float.TYPE, FLOAT);
    TYPES_BY_USERTYPE.put(Float.class, FLOAT);
    TYPES_BY_USERTYPE.put(Double.TYPE, DOUBLE);
    TYPES_BY_USERTYPE.put(Double.class, DOUBLE);
    TYPES_BY_USERTYPE.put(Date.class, DATETIME);
    TYPES_BY_USERTYPE.put(Calendar.class, DATETIME);
    TYPES_BY_USERTYPE.put(LocalDateTime.class, DATETIME);
    // The class a DATE is read as: without it validateValue() refused it, so a graph import could not write one back (issue #10202)
    TYPES_BY_USERTYPE.put(LocalDate.class, DATE);
    TYPES_BY_USERTYPE.put(ZonedDateTime.class, ZONED_DATETIME);
    TYPES_BY_USERTYPE.put(OffsetDateTime.class, DATETIME);
    TYPES_BY_USERTYPE.put(Instant.class, DATETIME);
    TYPES_BY_USERTYPE.put(String.class, STRING);
    TYPES_BY_USERTYPE.put(Enum.class, STRING);
    TYPES_BY_USERTYPE.put(byte[].class, BINARY);
    TYPES_BY_USERTYPE.put(Byte.class, BYTE);
    TYPES_BY_USERTYPE.put(Byte.TYPE, BYTE);
    TYPES_BY_USERTYPE.put(Character.class, STRING);
    TYPES_BY_USERTYPE.put(Character.TYPE, STRING);
    TYPES_BY_USERTYPE.put(BigDecimal.class, DECIMAL);
    TYPES_BY_USERTYPE.put(List.class, LIST);
    TYPES_BY_USERTYPE.put(Map.class, MAP);
    TYPES_BY_USERTYPE.put(EmbeddedDocument.class, EMBEDDED);
    TYPES_BY_USERTYPE.put(ImmutableEmbeddedDocument.class, EMBEDDED);
    TYPES_BY_USERTYPE.put(MutableEmbeddedDocument.class, EMBEDDED);
    TYPES_BY_USERTYPE.put(short[].class, ARRAY_OF_SHORTS);
    TYPES_BY_USERTYPE.put(int[].class, ARRAY_OF_INTEGERS);
    TYPES_BY_USERTYPE.put(long[].class, ARRAY_OF_LONGS);
    TYPES_BY_USERTYPE.put(float[].class, ARRAY_OF_FLOATS);
    TYPES_BY_USERTYPE.put(double[].class, ARRAY_OF_DOUBLES);
    TYPES_BY_USERTYPE.put(OffsetTime.class, OFFSET_TIME);
    TYPES_BY_USERTYPE.put(LocalTime.class, LOCAL_TIME);
    TYPES_BY_USERTYPE.put(CypherDuration.class, DURATION);
    // What a declared DURATION property converts, and an undeclared one stores as a duration (issue #13935)
    TYPES_BY_USERTYPE.put(Duration.class, DURATION);
    TYPES_BY_USERTYPE.put(Period.class, DURATION);

    BYTE.castable.add(BOOLEAN);
    SHORT.castable.addAll(Arrays.asList(BOOLEAN, BYTE));
    INTEGER.castable.addAll(Arrays.asList(BOOLEAN, BYTE, SHORT));
    LONG.castable.addAll(Arrays.asList(BOOLEAN, BYTE, SHORT, INTEGER));
    FLOAT.castable.addAll(Arrays.asList(BOOLEAN, BYTE, SHORT, INTEGER));
    DOUBLE.castable.addAll(Arrays.asList(BOOLEAN, BYTE, SHORT, INTEGER, LONG, FLOAT));
    DECIMAL.castable.addAll(Arrays.asList(BOOLEAN, BYTE, SHORT, INTEGER, LONG, FLOAT, DOUBLE));
  }

  final         String     name;
  private final int        id;
  private final byte       binaryType;
  final         Class<?>   javaDefaultType;
  private final Class<?>[] allowAssignmentFrom;
  private final Set<Type>  castable;

  Type(final String name, final int id, final byte binaryType, final Class<?> javaDefaultType,
      final Class<?>[] allowAssignmentBy) {
    this.name = name.toUpperCase(Locale.ENGLISH);
    this.id = id;
    this.binaryType = binaryType;
    this.javaDefaultType = javaDefaultType;
    this.allowAssignmentFrom = allowAssignmentBy;
    this.castable = new HashSet<>();
    this.castable.add(this);
  }

  /**
   * Return the type by ID.
   *
   * @param id The id to search
   *
   * @return The type if any, otherwise null
   */
  public static Type getById(final byte id) {
    if (id >= 0 && id < TYPES_BY_ID.length)
      return TYPES_BY_ID[id];
    return null;
  }

  /**
   * Return the type by binary type as byte.
   */
  public static Type getByBinaryType(final byte binaryType) {
    for (int i = 0; i < TYPES_BY_ID.length; i++) {
      if (TYPES_BY_ID[i].binaryType == binaryType)
        return TYPES_BY_ID[i];
    }
    return null;
  }

  public static void validateValue(final Object value) {
    if (value != null) {
      if (value instanceof String || value instanceof Number || value instanceof Map || value instanceof Collection)
        return;

      if (!TYPES_BY_USERTYPE.containsKey(value.getClass()))
        throw new IllegalArgumentException("Value '" + value + "' of class '" + value.getClass() + "' is not supported");
    }
  }

  /**
   * Get the identifier of the type. use this instead of {@link Enum#ordinal()} for guarantee a cross code version identifier.
   *
   * @return the identifier of the type.
   */
  public int getId() {
    return id;
  }

  /**
   * Return the correspondent type by checking the "assignability" of the class received as parameter.
   *
   * @param clazz Class to check
   *
   * @return OType instance if found, otherwise null
   */
  public static Type getTypeByClass(final Class<?> clazz) {
    if (clazz == null)
      return null;

    Type type = TYPES_BY_USERTYPE.get(clazz);
    if (type != null)
      return type;
    return getTypeByClassInherit(clazz);

  }

  private static Type getTypeByClassInherit(final Class<?> iClass) {
    if (iClass.isArray())
      return LIST;
    int priority = 0;
    boolean comparedAtLeastOnce;
    do {
      comparedAtLeastOnce = false;
      for (final Type type : TYPES) {
        if (type.allowAssignmentFrom.length > priority) {
          if (type.allowAssignmentFrom[priority].isAssignableFrom(iClass))
            return type;
          comparedAtLeastOnce = true;
        }
      }

      priority++;
    } while (comparedAtLeastOnce);
    return null;
  }

  public static Type getTypeByValue(final Object value) {
    if (value == null)
      return null;
    final Class<?> typez = value.getClass();
    final Type type = TYPES_BY_USERTYPE.get(typez);
    if (type != null)
      return type;

    final Type byType = getTypeByClassInherit(typez);

    return byType;
  }

  public static Type getTypeByName(final String name) {
    return TYPES_BY_NAME.get(name.toLowerCase(Locale.ENGLISH));
  }

  /**
   * The name a property declaration stores the type under (its JSON {@code type}) and {@link #getTypeByName} resolves, such as
   * {@code Float[]} for {@link #ARRAY_OF_FLOATS}: not always the constant's {@link #name()}.
   */
  public String getName() {
    return name;
  }

  /**
   * Convert types based on the iTargetClass parameter.
   *
   * @param value       Value to convert
   * @param targetClass Expected class
   *
   * @return The converted value or the original if no conversion was applied
   */
  public static Object convert(final Database database, final Object value, final Class<?> targetClass) {
    return convert(database, value, targetClass, null);
  }

  /**
   * The count of epoch days a number stands for in a conversion to a DATE. Only a value WRITTEN into a DATE property reads the
   * milliseconds of a UTC midnight as that day (issue #10865, see {@link DateUtils#dateNumberToEpochDays(long)}): that is where
   * a {@code LocalDate} query parameter or an HTTP client's date arrives as milliseconds. A conversion with no property behind
   * it, a comparison above all, keeps reading every number as a count of days, so a number never equals a date (#8913).
   */
  private static long dateNumberToEpochDays(final long number, final Property property) {
    return property != null ? DateUtils.dateNumberToEpochDays(number) : number;
  }

  /**
   * The value a DATE property holds once {@code value} is written into it, as reading it back answers it: its day, in the class
   * the database materialises a DATE as ({@code LocalDate} when there is no database, the default of
   * {@code arcadedb.dateImplementation}). A number, and a text that is an integral number, is read as a DATE property reads it
   * (a count of epoch days, or the milliseconds of a day, see {@link DateUtils#dateNumberToEpochDays(long)}), anything else as
   * {@link #convert} reads it into a {@code LocalDate}. This is a conversion asked for, not a write, so a value that is no date,
   * or a day the configured class cannot hold, answers {@code null} instead of refusing (issue #14884: SQL
   * {@code convert('date')} converted to {@code java.util.Date}, an instant, so it kept the time of day and read a number as
   * epoch milliseconds, and never equalled the DATE property written the same value).
   */
  public static Object convertToDateValueOrNull(final Database database, final Object value) {
    try {
      final long days;
      if (value instanceof Number number)
        days = DateUtils.dateNumberToEpochDays(DateUtils.numberToEpochUnits(number));
      else if (value instanceof String text && FileUtils.isLong(text))
        days = DateUtils.dateNumberToEpochDays(Long.parseLong(text));
      else if (convert(database, value, LocalDate.class) instanceof LocalDate day)
        days = day.toEpochDay();
      else
        return null;

      final Class<?> dateImplementation = database instanceof DatabaseInternal ? DATE.getJavaImplementation(database) : LocalDate.class;
      // a Date or a Calendar holds the milliseconds of the day's UTC midnight in a long
      if ((dateImplementation == Date.class || dateImplementation == Calendar.class) && Math.abs(days) > DateUtils.MAX_DATE_DAY_COUNT)
        return null;
      return DateUtils.date(database, days, dateImplementation);
    } catch (final IllegalArgumentException | DateTimeException e) {
      return null;
    }
  }

  /**
   * Issue #16391.
   * <p>
   * The day a text compared with a DATE property names, when the DATE is held as a {@code java.util.Date} or a {@code Calendar}:
   * the UTC midnight such a property stores for the same text and reads back, so a record written with a text is found by that
   * text. It is the reading of a write ({@link #convert(Database, Object, Class, Property)} with a DATE property): the patterns of
   * the schema, a text that is an integral number as the count of days a DATE reads, a text with an offset as the UTC day of its
   * instant, and a time of day cut away. Read as a DATETIME is, at the midnight of the default time zone of the JVM, the text
   * equalled no record off UTC, and a range missed or took the day itself.
   *
   * @return the day, or null when the text is no date or names a day a {@code Date} cannot hold
   */
  public static Date dateDayOfTextOrNull(final Database database, final String text) {
    try {
      if (FileUtils.isLong(text))
        // the milliseconds of a day are cut to the day, as the record stores them
        return new Date(DateUtils.dateNumberToEpochDays(Long.parseLong(text)) * DateUtils.MS_IN_A_DAY);
      return dayWrittenAsDate(database, text);
    } catch (final IllegalArgumentException | DateTimeException e) {
      return null;
    }
  }

  /**
   * True when {@code property} is a DATE column: a number written into it is a count of epoch days (or the milliseconds of a UTC
   * midnight) whatever Java class the DATE is held as, not the epoch milliseconds a {@code java.util.Date}, {@code Calendar} or
   * {@code LocalDateTime} target reads for a DATETIME (issue #10910).
   */
  private static boolean isDateProperty(final Property property) {
    return property != null && property.getType() == DATE;
  }

  /**
   * The epoch milliseconds a number written into a DATE column stands for when the DATE is held as a {@code java.util.Date} or a
   * {@code Calendar}, on the day {@link DateUtils#dateNumberToEpochDays(long)} reads, the one day every class of a DATE reads
   * for that number (issues #10910 and #11025): the UTC midnight of a day count, or the milliseconds a number read as
   * milliseconds already is. A day count is within {@link DateUtils#MAX_DATE_DAY_COUNT} of zero, so its milliseconds always fit
   * a {@code long}.
   */
  private static long dateNumberToEpochMillis(final long number) {
    final long days = DateUtils.dateNumberToEpochDays(number);
    return DateUtils.isDateNumberMillis(number) ? number : days * DateUtils.MS_IN_A_DAY;
  }

  /** The same for a DATE held as a {@code LocalDateTime} (issues #10910 and #11025). */
  private static LocalDateTime dateNumberToLocalDateTime(final long number) {
    final long days = DateUtils.dateNumberToEpochDays(number);
    return DateUtils.isDateNumberMillis(number) ? DateUtils.localDateTimeFromEpochMillis(number) : LocalDate.ofEpochDay(days).atStartOfDay();
  }

  /**
   * Same as {@link #convert(Database, Object, Class)}, but a failed conversion returns {@code null} instead of
   * throwing, for callers - typically a comparison across incompatible types - that need "no defined ordering"
   * rather than a raw parse exception (#5900).
   * <p>
   * This is now the ONLY way to get a {@code null} out of a failed conversion, and choosing between the two methods
   * is a real decision. {@code convert()} used to answer {@code null} for every exception that was not an
   * {@link IllegalArgumentException} - which is how a date literal it could not parse was silently stored as
   * {@code null} by an {@code INSERT} that reported success (issue #8090). It now refuses instead, so a WRITE path
   * must call {@code convert()} and a path that merely coerces values it did not write - a comparison, an index key
   * on a schemaless property where one heterogeneous row must not fail {@code CREATE INDEX} - calls this one.
   */
  public static Object convertOrNull(final Database database, final Object value, final Class<?> targetClass) {
    return convertOrNull(database, value, targetClass, null);
  }

  /**
   * Best-effort {@link #convert} that keeps the ORIGINAL value when it cannot be converted, rather than refusing it
   * or answering {@code null}.
   * <p>
   * This is the third of the three policies, and the one a client materializing a record it did not write needs. The
   * remote client runs with no {@link Database} in scope, so it cannot consult the schema's date patterns: a value
   * the server formatted with a custom pattern is simply not readable on that side. Handing back what the server
   * sent lets the caller deal with it; {@code null} would discard a value that arrived intact, and refusing would
   * fail the whole read over one column. {@code convert()} answered the original value here by falling off the end
   * of its branches, which issue #8090 turned into a refusal - this restores it as a stated contract rather than as
   * a side effect of where the branches happened to stop.
   * <p>
   * Three shapes of giving up are kept, not one. The date that motivates the policy arrives as a REFUSAL, and so does
   * a value the declared type cannot take (an {@code InconvertibleValueException}: a list for an INTEGER, an empty
   * string, a number out of range) - those two are kept, anything else propagates. But {@code convert()} can also give up SILENTLY, through its
   * own blanket handler, and that answers {@code null} for any target: a {@code List} handed to an {@code Integer}
   * column, say. The original is kept there too, for the same reason and with no date about it - the contract is
   * "never answers {@code null} for a non-null input", which is what {@code convertOrKeepNeverAnswersNullForANonNullValue}
   * pins.
   */
  public static Object convertOrKeep(final Database database, final Object value, final Class<?> targetClass,
      final Property property) {
    try {
      final Object converted = convert(database, value, targetClass, property);
      // A null out of a non-null in means convert() gave up internally - its blanket handler still answers null for
      // the failures that are neither IllegalArgumentException nor DateTimeException. Keeping the original there too
      // is what this method promises; letting that null through would discard a value that arrived intact by a route
      // this method cannot see.
      return converted == null && value != null ? value : converted;
    } catch (final InconvertibleValueException e) {
      // a value the declared type cannot take, read by a caller that has no schema to blame: keep what arrived
      LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
      return value;
    } catch (final ValueOutOfRangeException e) {
      // a number out of range is one of those for a declared property; without one it propagates, as it always did
      if (property == null)
        throw e;
      LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
      return value;
    } catch (final IllegalArgumentException e) {
      // Only a DATE/TIME parse failure is kept. That is the one this method exists for: the client has no schema in
      // scope, so a value the server formatted with a pattern it cannot see is unreadable HERE rather than wrong.
      // Every other refusal - a value of a shape no branch can take at all - failed the read before issue #8090 and
      // still does: widening the leniency to those would turn a genuinely mismatched field into a silent
      // pass-through, which is not what having no schema to read dates with has anything to do with.
      if (!isUnreadableDate(e))
        throw e;

      LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
      return value;
    }
  }

  public static Object convertOrKeep(final Database database, final Object value, final Class<?> targetClass) {
    return convertOrKeep(database, value, targetClass, null);
  }

  /**
   * Same as {@link #convert(Database, Object, Class)}, but an unreadable DATE/TIME value answers {@code null}
   * instead of throwing. This is the rule for an INDEX KEY, and it is deliberately narrower than
   * {@link #convertOrNull(Database, Object, Class)}.
   * <p>
   * A key reaching an index is whatever the records already hold, and on a schemaless property (a Cypher label, say)
   * that can include a date the index's settled type cannot read. Such a row has to index under a null key and let
   * the build carry on: refusing it would make one heterogeneous record fail {@code CREATE INDEX} outright, and,
   * since {@code build()} rethrows, would also fail an ordinary {@code INSERT} that used to index a null key and
   * continue - a regression {@code convert()} becoming strict in issue #8090 would otherwise have caused.
   * <p>
   * Every OTHER refusal still fails the build, exactly as it did before that change (this method passes no property, so
   * the refusals reserved for a declared property never reach it): a non-numeric string reaching a
   * {@code LONG} key raised {@link NumberFormatException} through {@code convert()} then and still does. Using
   * {@code convertOrNull()} here instead would swallow those too, silently indexing a genuinely mismatched value
   * under a null key - a widening that has nothing to do with the date parsing this rule exists for.
   */
  public static Object convertIndexKeyOrNull(final Database database, final Object value, final Class<?> targetClass) {
    try {
      return convert(database, value, targetClass);
    } catch (final IllegalArgumentException e) {
      if (!isUnreadableDate(e))
        throw e;

      LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
      return null;
    }
  }

  /**
   * Whether {@code value}, the operand of an index LOOKUP (an equality, an {@code IN} element or a range bound), can be read as a key of
   * {@code targetClass} (issue #10541). A value of a kind the key type cannot hold - a {@code LocalDate} for a BOOLEAN key, a list for an
   * INTEGER one - is answered by {@link #convertIndexKeyOrNull} in one of two ways that are not a key: left as it was, which the key
   * comparison then casts ({@code ClassCastException}, or "Comparison between type N and N not supported"), or {@code null}, which a
   * range bound reads as "no bound" and answers every row. A lookup of such a value matches no entry, as the same predicate matches no
   * row without the index.
   * <p>
   * Only the scalar key classes are held to it, the ones whose conversion has a defined result: string, boolean, the numbers and the
   * temporals. A key class with a structure of its own (a RID, an array, an embedded document) keeps the conversion it had.
   * A {@code null} value is not asked about: it is a lookup of the null key, which the index answers on its own.
   */
  public static boolean canBeIndexLookupKey(final Database database, final Object value, final Class<?> targetClass) {
    if (value == null || targetClass == null || !isScalarKeyClass(targetClass))
      return true;

    final Object converted;
    try {
      converted = convertIndexKeyOrNull(database, value, targetClass);
    } catch (final IllegalArgumentException e) {
      // a value the key type cannot read ('7.0' for an INTEGER key, a number past the range of the type) equals no key (issue #8888)
      return false;
    }
    return isReadAsIndexKey(value, converted, targetClass);
  }

  /**
   * Whether {@code converted}, what {@link #convertIndexKeyOrNull} made of the lookup value {@code original}, is a key of
   * {@code targetClass}. For the caller that has converted the value already and so does not convert it twice, see
   * {@link #canBeIndexLookupKey}.
   */
  public static boolean isReadAsIndexKey(final Object original, final Object converted, final Class<?> targetClass) {
    if (original == null || targetClass == null || !isScalarKeyClass(targetClass))
      return true;
    if (!targetClass.isInstance(converted))
      return false;
    // A boolean is no number, a number no boolean and an empty text no number, which the conversion reads as 1 / 0, true and 0: the
    // comparison operators answer no row for them on whichever side they stand (issue #14487), and so does the lookup
    if (Number.class.isAssignableFrom(targetClass))
      return !(original instanceof Boolean) && !(original instanceof String text && text.isEmpty());
    if (targetClass == Boolean.class)
      return !(original instanceof Number);
    return true;
  }

  /**
   * {@link #canBeIndexLookupKey(Database, Object, Class)} for a key of the binary type {@code keyType}, which also holds the
   * collection key types to it (issue #12792): a LIST key is only read from a collection or an array, a MAP key only from a map.
   * Any other value was left as it was (or serialized) and cast by the key comparison, while it matches no row without the index.
   */
  public static boolean canBeIndexLookupKey(final Database database, final Object value, final byte keyType) {
    return canBeCollectionIndexKey(value, keyType) && canBeIndexLookupKey(database, value, BinaryTypes.getClassFromType(keyType));
  }

  /** {@link #isReadAsIndexKey(Object, Object, Class)} for a key of the binary type {@code keyType}, collection key types included. */
  public static boolean isReadAsIndexKey(final Object original, final Object converted, final byte keyType) {
    return canBeCollectionIndexKey(original, keyType) && isReadAsIndexKey(original, converted, BinaryTypes.getClassFromType(keyType));
  }

  private static boolean canBeCollectionIndexKey(final Object value, final byte keyType) {
    if (value == null)
      return true;
    return switch (keyType) {
      case BinaryTypes.TYPE_LIST -> value instanceof Collection || value.getClass().isArray();
      case BinaryTypes.TYPE_MAP -> value instanceof Map;
      // a LINK is read from a record or a RID, or from the text of a RID
      case BinaryTypes.TYPE_RID, BinaryTypes.TYPE_COMPRESSED_RID -> value instanceof Identifiable || value instanceof String text && RID.is(text);
      // a BINARY is also read from a list of numbers, the form a JSON array of bytes arrives in (issue #6061 follow-up)
      case BinaryTypes.TYPE_BINARY -> value instanceof byte[] || value instanceof Binary
          || (value instanceof Collection<?> || value instanceof JSONArray) && areNumbers((Iterable<?>) value, false);
      case BinaryTypes.TYPE_DURATION -> value instanceof CypherDuration || value instanceof Duration || value instanceof Period
          || value instanceof String text && isDurationText(text);
      case BinaryTypes.TYPE_ARRAY_OF_SHORTS, BinaryTypes.TYPE_ARRAY_OF_INTEGERS, BinaryTypes.TYPE_ARRAY_OF_LONGS -> canBeNumberArrayKey(value, true);
      case BinaryTypes.TYPE_ARRAY_OF_FLOATS, BinaryTypes.TYPE_ARRAY_OF_FLOATS_FIXED, BinaryTypes.TYPE_ARRAY_OF_DOUBLES,
           BinaryTypes.TYPE_ARRAY_OF_DOUBLES_FIXED -> canBeNumberArrayKey(value, false);
      default -> true;
    };
  }

  private static boolean isDurationText(final String text) {
    try {
      return CypherDuration.parse(text) != null;
    } catch (final RuntimeException e) {
      return false;
    }
  }

  /**
   * A primitive numeric array, or an array, a collection or a JSON array of numbers: what {@link #convert} reads an ARRAY_OF_* key
   * from. A null or non-numeric element is refused, as the conversion refuses it. For an integral key type a fractional element is
   * refused too: the conversion truncates it (1.5 to 1) and the lookup found a key the same predicate does not match without the
   * index.
   */
  private static boolean canBeNumberArrayKey(final Object value, final boolean integral) {
    if (value instanceof double[] doubles) {
      if (integral)
        for (final double element : doubles)
          if (element != Math.rint(element))
            return false;
      return true;
    }
    if (value instanceof float[] floats) {
      if (integral)
        for (final float element : floats)
          if (element != Math.rint(element))
            return false;
      return true;
    }
    if (value.getClass().isArray()) {
      final Class<?> component = value.getClass().getComponentType();
      if (component.isPrimitive())
        return component != boolean.class && component != char.class;
      return areNumbers(Arrays.asList((Object[]) value), integral);
    }
    return (value instanceof Collection<?> || value instanceof JSONArray) && areNumbers((Iterable<?>) value, integral);
  }

  private static boolean areNumbers(final Iterable<?> elements, final boolean integral) {
    for (final Object element : elements)
      if (!(element instanceof Number number) || integral && !isWholeNumber(number))
        return false;
    return true;
  }

  private static boolean isWholeNumber(final Number number) {
    if (number instanceof Double || number instanceof Float)
      return number.doubleValue() == Math.rint(number.doubleValue());
    if (number instanceof BigDecimal decimal)
      return decimal.signum() == 0 || decimal.stripTrailingZeros().scale() <= 0;
    return true;
  }

  /**
   * Whether {@code targetClass} is one of the scalar key classes the index lookup checks hold to: string, boolean, numbers and
   * temporals.
   */
  public static boolean isScalarKeyClass(final Class<?> targetClass) {
    return targetClass == String.class || targetClass == Boolean.class || Number.class.isAssignableFrom(targetClass)
        || Temporal.class.isAssignableFrom(targetClass) || Date.class.isAssignableFrom(targetClass)
        || Calendar.class.isAssignableFrom(targetClass);
  }

  /**
   * The text of a floating point or decimal number as an index key over a STRING key type of a property that is not declared,
   * which is what a Cypher index on a property that no record had yet falls back to (a declared STRING property keeps the
   * text it holds). One number has to be one key whatever type it was written with: 3 and 3.0 and
   * 3.00 are equal for Cypher, and the default spellings ("3", "3.0", "3.00") would put them under three keys, so an equality
   * lookup, a MERGE or a unique constraint on one would miss the others (issue #8993). The shortest decimal of a float or double
   * (widenFloat for a float, so 0.1f reads as 0.1), without trailing zeros and without an exponent, is the spelling of the integer
   * types too. NaN and the infinities have no decimal form and keep their own text.
   */
  public static String canonicalNumberKey(final Object number) {
    final BigDecimal decimal;
    if (number instanceof BigDecimal bigDecimal)
      decimal = bigDecimal;
    else {
      final double d;
      if (number instanceof Float f)
        d = widenFloat(f);
      else if (number instanceof Double dbl)
        d = dbl;
      else
        throw new IllegalArgumentException("Not a floating point or decimal number: " + number);
      if (Double.isNaN(d) || Double.isInfinite(d))
        return Double.toString(d);
      decimal = BigDecimal.valueOf(d);
    }
    if (decimal.signum() == 0)
      return "0";
    // a plain spelling of an extreme exponent is as long as the exponent: such a number keeps its scientific text
    if (Math.abs((long) decimal.precision() - decimal.scale()) > 400)
      return decimal.stripTrailingZeros().toString();
    return decimal.stripTrailingZeros().toPlainString();
  }

  /**
   * Answers whether a refusal out of {@code convert()} is a date/time value it could not read, as opposed to a value
   * of a shape the target type cannot take at all. Only the date arm wraps its cause, so the cause is what tells the
   * two apart - see the {@link DateTimeException} catch in {@code convert()}.
   */
  private static boolean isUnreadableDate(final IllegalArgumentException e) {
    return e.getCause() instanceof DateTimeException;
  }

  /**
   * The targets whose conversion reads a date or a time, and so the ones for which a {@link DateTimeException} out
   * of {@code convert()} means "this value cannot be read" rather than something unrelated that happened to be
   * raised under the same try.
   */
  private static boolean isDateTimeTarget(final Class<?> targetClass) {
    return targetClass.equals(Date.class) || targetClass.equals(Calendar.class) || targetClass.equals(LocalDate.class)
        || targetClass.equals(LocalDateTime.class) || targetClass.equals(ZonedDateTime.class)
        || targetClass.equals(Instant.class) || targetClass.equals(OffsetTime.class) || targetClass.equals(LocalTime.class)
        || targetClass.equals(CypherDuration.class);
  }

  /** The time of day {@code time} names, read on the UTC clock: the reading a LOCAL_TIME gives a time that carries an offset. */
  private static LocalTime utcWallClock(final OffsetTime time) {
    return time.withOffsetSameInstant(ZoneOffset.UTC).toLocalTime();
  }

  /**
   * {@link #convertOrNull(Database, Object, Class)} carrying the target {@link Property}, so a datetime keeps being
   * truncated to the precision the column declares while a value that cannot be converted still answers
   * {@code null} instead of throwing.
   */
  public static Object convertOrNull(final Database database, final Object value, final Class<?> targetClass,
      final Property property) {
    try {
      return convert(database, value, targetClass, property);
    } catch (final IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * When a property is declared as a collection ({@code LIST}/{@code MAP}) with a scalar {@code ofType} (e.g. {@code LIST OF LONG}),
   * returns a copy of the collection with every plain scalar entry converted to the declared {@code ofType}. Returns {@code null}
   * when no coercion applies, so the caller falls through to the normal conversion path. Nested documents, collections and links are
   * left untouched so validation can still report structural mismatches with its specific messages (issue #5261).
   */
  private static Object coerceCollectionOfType(final Database database, final Object value, final Class<?> targetClass,
      final Property property) {
    if (property == null)
      return null;

    final String ofTypeName = property.getOfType();
    if (ofTypeName == null)
      return null;

    final Type ofType = getTypeByName(ofTypeName);
    if (ofType == null)
      // The "ofType" refers to an embedded document type, not a scalar: nothing to coerce here.
      return null;

    // getJavaImplementation, not the default: a LIST OF DATE / DATETIME holds what the database materialises those as (#9111)
    final Class<?> ofClass = ofType.getJavaImplementation(database);

    if (value instanceof Map<?, ?> sourceMap && Map.class.isAssignableFrom(targetClass)) {
      final Map<Object, Object> result = new LinkedHashMap<>(sourceMap.size());
      for (final Map.Entry<?, ?> entry : sourceMap.entrySet())
        result.put(entry.getKey(), coerceScalarItem(database, entry.getValue(), ofClass, ofType, property));
      return result;
    } else if (value instanceof Collection<?> sourceCollection && List.class.isAssignableFrom(targetClass)) {
      final List<Object> result = new ArrayList<>(sourceCollection.size());
      for (final Object item : sourceCollection)
        result.add(coerceScalarItem(database, item, ofClass, ofType, property));
      return result;
    } else if (List.class.isAssignableFrom(targetClass) && isPrimitiveNumberArray(value)) {
      // a primitive array (long[], int[]...) is the same list of numbers, converted element by element
      final List<Object> items = primitiveArrayToList(value);
      final List<Object> result = new ArrayList<>(items.size());
      for (final Object item : items)
        result.add(coerceScalarItem(database, item, ofClass, ofType, property));
      return result;
    } else if (List.class.isAssignableFrom(targetClass) && isPlainScalar(value, ofType)) {
      // a scalar written to a LIST OF <type> is wrapped as one element, converted like the elements of a list are (#9028)
      final List<Object> result = new ArrayList<>(1);
      result.add(coerceScalarItem(database, value, ofClass, ofType, property));
      return result;
    }

    return null;
  }

  private static boolean isPlainScalar(final Object item, final Type ofType) {
    return item instanceof Number || item instanceof Boolean || item instanceof CharSequence || item instanceof Character
        || (ofType.isDateOrDateTime() && isDateValue(item));
  }

  /**
   * @return true for the values a DATE or DATETIME property accepts as a date: {@link Date}, {@link Calendar} and the
   * {@code java.time} instant/date types (#9111)
   */
  public static boolean isDateValue(final Object value) {
    return value instanceof Date || value instanceof Calendar || value instanceof LocalDate || value instanceof LocalDateTime
        || value instanceof ZonedDateTime || value instanceof OffsetDateTime || value instanceof Instant;
  }

  /**
   * @return true for DATE and every DATETIME precision
   */
  public boolean isDateOrDateTime() {
    return this == DATE || this == DATETIME || this == DATETIME_SECOND || this == DATETIME_MICROS || this == DATETIME_NANOS;
  }

  private static Object coerceScalarItem(final Database database, final Object item, final Class<?> ofClass,
      final Type ofType, final Property property) {
    if (item == null)
      return null;

    // Only coerce plain scalar values; leave nested documents/collections/links to the validation layer.
    // a date value is only coerced towards a date type: in a LIST OF STRING / INTEGER it stays what it is, for the
    // validator to refuse (#9111)
    if (isPlainScalar(item, ofType)) {
      // A number written into a LIST/MAP OF DATE is read like one written into a DATE property: the milliseconds of a UTC
      // midnight are that day (issue #10865). Done here because the item is converted with no property, see below
      if (ofType == DATE && item instanceof Number number) {
        if (ofClass == LocalDate.class)
          return DateUtils.date(database, DateUtils.dateNumberToEpochDays(DateUtils.numberToEpochUnits(number)), LocalDate.class);
        // and the same under a java.util.Date / Calendar / LocalDateTime implementation of the DATE (issue #10910)
        if (ofClass == Date.class)
          return new Date(dateNumberToEpochMillis(DateUtils.numberToEpochUnits(number)));
        if (ofClass == Calendar.class) {
          final Calendar calendar = Calendar.getInstance();
          calendar.setTimeInMillis(dateNumberToEpochMillis(DateUtils.numberToEpochUnits(number)));
          return calendar;
        }
        if (ofClass == LocalDateTime.class)
          return dateNumberToLocalDateTime(DateUtils.numberToEpochUnits(number));
      }
      // the declared property is carried so a number out of the element range is refused instead of clamped; a date
      // conversion expects a date property, not the collection one
      final Object converted = convert(database, item, ofClass, ofType.isDateOrDateTime() ? null : property);
      if (ofType == DATETIME_SECOND || ofType == DATETIME || ofType == DATETIME_MICROS)
        return narrowDateTime(database, converted, ofClass, ofType);
      return converted;
    }

    return item;
  }

  /**
   * Narrows an element of a LIST / MAP OF DATETIME_SECOND, DATETIME or DATETIME_MICROS to the declared precision, the value a
   * scalar of that type reads back: the serializer stores an element at its own precision, and the BY ITEM index keys it at
   * the declared one (#15003). The same epoch round trip as the scalar serializer, so an instant before 1970 is floored too.
   */
  private static Object narrowDateTime(final Database database, final Object value, final Class<?> ofClass, final Type ofType) {
    if (value == null || !ofClass.isInstance(value))
      return value;
    final ChronoUnit precision = DateUtils.getPrecisionFromType(ofType);
    final Long timestamp = DateUtils.dateTimeToTimestampExact(database, value, precision);
    if (timestamp == null)
      return value;
    return DateUtils.dateTime(database, timestamp, precision, ofClass, precision);
  }

  /**
   * The index key of a list or an array on a property that is not declared (key type STRING): the text of its elements, with
   * each floating point or decimal number spelled as {@link #canonicalNumberKey} spells a single one, nested lists and arrays
   * too. [1.0], [1] and a double[] or long[] of 1 are equal for Cypher, so they are one key: an equality seek finds them all.
   */
  public static String canonicalListKey(final Object arrayOrCollection) {
    return elementsText(arrayOrCollection, true);
  }

  /**
   * The text of an array's or a collection's elements, as {@code List.toString()} writes the list of the same elements, with
   * nested arrays and collections written the same way: an array is stored as a list, so an array inside one comes back from
   * a reload as an array inside a list, and both have to give the text the value was keyed under.
   */
  private static String elementsText(final Object arrayOrCollection, final boolean canonicalNumbers) {
    final StringBuilder text = new StringBuilder().append('[');
    if (arrayOrCollection instanceof Collection<?> collection) {
      boolean first = true;
      for (final Object element : collection) {
        if (!first)
          text.append(", ");
        first = false;
        appendElement(text, element, canonicalNumbers);
      }
    } else {
      final int length = Array.getLength(arrayOrCollection);
      for (int i = 0; i < length; i++) {
        if (i > 0)
          text.append(", ");
        appendElement(text, Array.get(arrayOrCollection, i), canonicalNumbers);
      }
    }
    return text.append(']').toString();
  }

  /**
   * The text of a map's entries, as {@code AbstractMap.toString()} writes them ("{a=1, b=[2]}"), with an array or a collection
   * written as {@link #elementsText} writes it. A number in a map is never canonical, even inside a list key: the text of a map is
   * the one {@code toString()} gave before arrays were written as their content, so a key stored before reads the same.
   */
  private static String mapText(final Map<?, ?> map) {
    final StringBuilder text = new StringBuilder().append('{');
    boolean first = true;
    for (final Map.Entry<?, ?> entry : map.entrySet()) {
      if (!first)
        text.append(", ");
      first = false;
      appendElement(text, entry.getKey(), false);
      text.append('=');
      appendElement(text, entry.getValue(), false);
    }
    return text.append('}').toString();
  }

  /** The two arrays a STRING property takes as their content (see {@code convert}): what an HTTP request leaves for a list. */
  private static boolean isArrayWithText(final Class<?> arrayClass) {
    return arrayClass == long[].class || arrayClass == double[].class;
  }

  /**
   * Whether a STRING property refuses the value: a map, an embedded document, an array other than the two an HTTP request leaves for
   * a list, or a collection that holds one of them at any depth. The text of a map ({@code {a=x}}) is no format anything reads back
   * (issue #14485) and the text of an array is its identity hash (issue #14919). A list of scalars keeps its text (issue #12896).
   */
  private static boolean isRefusedByStringProperty(final Object value) {
    if (value instanceof Collection<?> collection) {
      for (final Object element : collection)
        if (isRefusedByStringProperty(element))
          return true;
      return false;
    }
    return value instanceof Map || value instanceof EmbeddedDocument || value != null && value.getClass().isArray()
        && !isArrayWithText(value.getClass());
  }

  private static void appendElement(final StringBuilder text, final Object element, final boolean canonicalNumbers) {
    if (element == null)
      text.append("null");
    else if (element instanceof Collection || element.getClass().isArray())
      text.append(elementsText(element, canonicalNumbers));
    else if (element instanceof Map<?, ?> map)
      text.append(mapText(map));
    else if (canonicalNumbers && (element instanceof Double || element instanceof Float || element instanceof BigDecimal))
      text.append(canonicalNumberKey(element));
    else if (element instanceof Document document && hasRecordText(document))
      recordText(text, document);
    else
      text.append(element);
  }

  /** Whether {@link #recordText} spells this document: a saved record, or an embedded document. */
  private static boolean hasRecordText(final Document document) {
    return document.getIdentity() != null || document instanceof EmbeddedDocument;
  }

  /**
   * The text of a record as the STRING key of an index (issue #13414), the same whether a mutable or an immutable document holds
   * it, which their {@code toString()} are not: an insert keys the mutable document it writes, while an update, a delete, a
   * rebuild and CHECK DATABASE key the document read back from the stored record, so the two spellings left entries that no
   * removal found and that the check reported as stale.
   * <ul>
   *   <li>a saved record is a link, named by its identity ({@code #3:0}), which is what the stored record holds for it;</li>
   *   <li>an embedded document is its content, spelled as the mutable one always spelled it, so the entries an insert wrote
   *   before keep their key: {@code @Emb[x=0,tags=[a, b]]}, the properties in the order the record stores them. An array is its
   *   content, nested lists, maps and records are written by the same rules.</li>
   * </ul>
   */
  private static StringBuilder recordText(final StringBuilder text, final Document document) {
    final RID identity = document.getIdentity();
    if (identity != null)
      return text.append(identity);

    final String typeName = document.getTypeName();
    if (typeName != null)
      text.append('@').append(typeName);
    text.append('[');
    boolean first = true;
    for (final Map.Entry<String, Object> entry : document.propertiesAsMap().entrySet()) {
      if (!first)
        text.append(',');
      first = false;
      text.append(entry.getKey()).append('=');
      appendElement(text, entry.getValue(), false);
    }
    return text.append(']');
  }

  /**
   * Note for anyone adding a branch to the body below: the {@code catch (DateTimeException)} at the end covers the
   * WHOLE of it, not only the date branches, which are scattered through it. What keeps that honest is the target -
   * a DATE/TIME target refuses, everything else keeps the {@code null} it would have had - so a new branch throwing
   * a {@link DateTimeException} for an unrelated reason is not silently escalated into a refusal. It does mean the
   * decision is made on the target rather than on which branch raised it, so a new DATE/TIME target belongs in
   * {@code isDateTimeTarget} as well as here.
   */
  public static Object convert(final Database database, final Object value, Class<?> targetClass, final Property property) {
    if (value == null)
      return null;

    if (targetClass == null)
      return value;

    // A WRITE TO A DECLARED PROPERTY THAT DID NOT COME THROUGH A RECORD (MutableDocument.set UNWRAPS FIRST): A QUERY RESULT IS
    // CONVERTED AS THE RECORD OR THE MAP IT STANDS FOR, NEVER REFUSED FOR BEING A WRAPPER (issue #10737)
    if (property != null && value instanceof Result)
      return convert(database, toRecordValue(value), targetClass, property);

    // Coerce the nested scalar values of a collection declared with a scalar "ofType" (e.g. LIST OF LONG, MAP OF LONG) to the
    // declared type. JSON parsing on the write path (e.g. the remote client re-serializing a full record with UPDATE ... CONTENT)
    // loses the distinction between Long and Integer for values that fit the 32-bit range, so the container is assignable but its
    // entries carry the wrong scalar type and would be rejected by validation (issue #5261).
    final Object coerced = coerceCollectionOfType(database, value, targetClass, property);
    if (coerced != null)
      return coerced;

    final Class<?> valueClass = value.getClass();

    if (property == null || property.getType() == ZONED_DATETIME ||
        !(value instanceof LocalDateTime) &&
            !(value instanceof ZonedDateTime) &&
            !(value instanceof Instant)) {
      if (valueClass.equals(targetClass))
        // SAME TYPE: DON'T CONVERT IT
        return value;

      if (targetClass.isAssignableFrom(valueClass))
        // COMPATIBLE TYPES: DON'T CONVERT IT
        return value;
    }

    try {
      if (targetClass.equals(String.class)) {
        // A value read from text whose type the client left unspecified is that text as a STRING (issue #12711)
        if (value instanceof SourceText source)
          return source.sourceText();
        // An array's toString() is its class code and identity hash ("[B@72e34f77"): not the content, not stable, and not
        // reversible. Refuse it rather than store that (issue #9041), except the two arrays an HTTP request leaves in a value
        // (see unwrapNestedPrimitiveArrays): a list nested in a map parameter arrives as a long[] / double[] and is stored as
        // "[1, 2]", the text the same list has (issue #12896)
        // A map, an embedded document and a collection holding one of them or such an array are refused as well (issues #14485, #14919)
        if (property != null && isRefusedByStringProperty(value))
          throw inconvertible(value, "STRING", property);
        // Without a property - an index key of an undeclared property, whose key type is STRING - the identity text was a key no
        // seek found and no update or delete removed: the text of the content is the key (issue #11578). A collection is written
        // the same way, so an array nested in it is its content too. A collection or a map without an array keeps the text its
        // toString() gives.
        if (valueClass.isArray() || value instanceof Collection)
          return elementsText(value, false);
        if (value instanceof Map<?, ?> map)
          return mapText(map);
        // A zoned datetime keeps the text form Cypher gave it before it had a native type (issue #8572)
        if (value instanceof ZonedDateTime zoned)
          return new CypherDateTime(zoned).toString();
        // A record is one text whichever class holds it: the mutable document an insert keys and the one read back from the stored
        // record that an update, a delete and CHECK DATABASE key spell it differently with toString() (issue #13414)
        if (value instanceof Document document && hasRecordText(document))
          return recordText(new StringBuilder(), document).toString();
        return value.toString();
      }
      else if (value instanceof Binary binary && targetClass.isAssignableFrom(byte[].class))
        return binary.toByteArray();
      else if (byte[].class.isAssignableFrom(valueClass)) {
        // with a declared property the value must be one it can hold: a byte[] left in an INTEGER or BOOLEAN property
        // would reach the serializer as is. Without a property this stays the plain pass-through.
        if (property != null && !targetClass.isAssignableFrom(byte[].class))
          throw inconvertible(value, targetClass.getSimpleName(), property);
        return value;
      } else if (value instanceof JSONArray jsonArray) {
        // JSONArray is an Iterable but not a java.util.Collection, so without this branch it would fall through to
        // the singleton-List case below and get wrapped as a single element instead of having its items copied.
        // Normalize it to a real List and re-enter the conversion so the collection/array branches handle it (issue #5091).
        return convert(database, jsonArray.toList(), targetClass, property);
      } else if ((value instanceof int[] || value instanceof short[]) && (isArrayOfNumbers(targetClass) || targetClass == byte[].class)) {
        // Widened to long[], which is lossless, and converted by the long[] branches below, which narrow to every
        // ARRAY_OF_* target with the range checks (issue #10938: an int[] for an ARRAY_OF_FLOATS had no branch), and to the
        // byte[] of a BINARY property (issue #14769)
        return convert(database, toLongArray(value), targetClass, property);
      } else if (value instanceof Object[] items && isArrayOfNumbers(targetClass)) {
        // A boxed array (Float[], Double[], Number[], Object[]) is converted item by item by the collection branches below,
        // which refuse a null or non-numeric item (issue #10938)
        return convert(database, Arrays.asList(items), targetClass, property);
      } else if (targetClass.equals(float[].class) && value instanceof Collection<?> collection) {
        // Convert Collection to float[]
        final float[] array = new float[collection.size()];
        int i = 0;
        // a finite item that overflows to an infinity is refused, as for a FLOAT property (issue #10938)
        for (final Object item : collection)
          array[i++] = narrowToFloat(requireNonNullNumber(item, "FLOAT", property), property);
        return array;
      } else if (targetClass.equals(float[].class) && value instanceof double[] src) {
        // Fast path: primitive narrowing copy, refusing a finite item that overflows to an infinity (issue #10938)
        final float[] array = new float[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = narrowToFloat(src[i], property);
        return array;
      } else if (targetClass.equals(float[].class) && value instanceof long[] src) {
        final float[] array = new float[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = src[i];
        return array;
      } else if (targetClass.equals(double[].class) && value instanceof Collection<?> collection) {
        // Convert Collection to double[]
        final double[] array = new double[collection.size()];
        int i = 0;
        for (final Object item : collection)
          array[i++] = narrowToDouble(requireNonNullNumber(item, "DOUBLE", property), property);
        return array;
      } else if (targetClass.equals(double[].class) && value instanceof float[] src) {
        // Issue #3864 follow-up: HTTP vector params arrive as float[] from JSON parsing.
        final double[] array = new double[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = src[i];
        return array;
      } else if (targetClass.equals(double[].class) && value instanceof long[] src) {
        final double[] array = new double[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = src[i];
        return array;
      } else if (targetClass.equals(int[].class) && value instanceof Collection<?> collection) {
        // Convert Collection to int[]
        final int[] array = new int[collection.size()];
        int i = 0;
        for (final Object item : collection)
          array[i++] = narrowToIntegral((Number) item, Integer.MIN_VALUE, Integer.MAX_VALUE, "INTEGER", property).intValue();
        return array;
      } else if (targetClass.equals(int[].class) && value instanceof long[] src) {
        final int[] array = new int[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (int) narrowToIntegral(src[i], Integer.MIN_VALUE, Integer.MAX_VALUE, "INTEGER", property);
        return array;
      } else if (targetClass.equals(int[].class) && value instanceof double[] src) {
        final int[] array = new int[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (int) narrowToIntegral(src[i], Integer.MIN_VALUE, Integer.MAX_VALUE, "INTEGER", property);
        return array;
      } else if (targetClass.equals(int[].class) && value instanceof float[] src) {
        final int[] array = new int[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (int) narrowToIntegral(src[i], Integer.MIN_VALUE, Integer.MAX_VALUE, "INTEGER", property);
        return array;
      } else if (targetClass.equals(long[].class) && value instanceof Collection<?> collection) {
        // Convert Collection to long[]. LONG is the widest integral type: besides the NaN guard, only a value beyond the
        // 64-bit range is refused (see narrowToIntegral()).
        final long[] array = new long[collection.size()];
        int i = 0;
        for (final Object item : collection)
          array[i++] = narrowToIntegral((Number) item, Long.MIN_VALUE, Long.MAX_VALUE, "LONG", property).longValue();
        return array;
      } else if (targetClass.equals(long[].class) && value instanceof double[] src) {
        // LONG is the widest integral type: besides the NaN guard, only a value beyond the 64-bit range is refused (see narrowToIntegral()).
        final long[] array = new long[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = narrowToIntegral(src[i], Long.MIN_VALUE, Long.MAX_VALUE, "LONG", property);
        return array;
      } else if (targetClass.equals(long[].class) && value instanceof float[] src) {
        final long[] array = new long[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = narrowToIntegral(src[i], Long.MIN_VALUE, Long.MAX_VALUE, "LONG", property);
        return array;
      } else if (targetClass.equals(short[].class) && value instanceof Collection<?> collection) {
        // Convert Collection to short[]
        final short[] array = new short[collection.size()];
        int i = 0;
        for (final Object item : collection)
          array[i++] = narrowToIntegral((Number) item, Short.MIN_VALUE, Short.MAX_VALUE, "SHORT", property).shortValue();
        return array;
      } else if (targetClass.equals(short[].class) && value instanceof long[] src) {
        final short[] array = new short[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (short) narrowToIntegral(src[i], Short.MIN_VALUE, Short.MAX_VALUE, "SHORT", property);
        return array;
      } else if (targetClass.equals(short[].class) && value instanceof double[] src) {
        final short[] array = new short[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (short) narrowToIntegral(src[i], Short.MIN_VALUE, Short.MAX_VALUE, "SHORT", property);
        return array;
      } else if (targetClass.equals(short[].class) && value instanceof float[] src) {
        final short[] array = new short[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (short) narrowToIntegral(src[i], Short.MIN_VALUE, Short.MAX_VALUE, "SHORT", property);
        return array;
      } else if (targetClass.equals(byte[].class) && value instanceof Collection<?> collection) {
        // Convert Collection to byte[] for a BINARY property (issue #6061 follow-up): a JSON array
        // received over the wire (e.g. from RemoteGraphBatch) parses into a List<Number>, which had
        // no narrowing path back to byte[] and was silently stored as an untyped List instead.
        final byte[] array = new byte[collection.size()];
        int i = 0;
        for (final Object item : collection)
          array[i++] = narrowToIntegral((Number) item, Byte.MIN_VALUE, Byte.MAX_VALUE, "BYTE", property).byteValue();
        return array;
      } else if (targetClass.equals(byte[].class) && value instanceof long[] src) {
        // The same list nested in a map parameter (INSERT ... CONTENT :c, UPDATE ... MERGE :m) arrives as a primitive array,
        // long[] or double[] (issue #14769): narrowed item by item with the same BYTE range check, without boxing
        final byte[] array = new byte[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (byte) narrowToIntegral(src[i], Byte.MIN_VALUE, Byte.MAX_VALUE, "BYTE", property);
        return array;
      } else if (targetClass.equals(byte[].class) && value instanceof double[] src) {
        final byte[] array = new byte[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (byte) narrowToIntegral(src[i], Byte.MIN_VALUE, Byte.MAX_VALUE, "BYTE", property);
        return array;
      } else if (targetClass.equals(byte[].class) && value instanceof float[] src) {
        final byte[] array = new byte[src.length];
        for (int i = 0; i < src.length; i++)
          array[i] = (byte) narrowToIntegral(src[i], Byte.MIN_VALUE, Byte.MAX_VALUE, "BYTE", property);
        return array;
      } else if (targetClass.isEnum()) {
        if (value instanceof Number number)
          return ((Class<Enum>) targetClass).getEnumConstants()[number.intValue()];
        return Enum.valueOf((Class<Enum>) targetClass, value.toString());
      } else if (targetClass.equals(Byte.TYPE) || targetClass.equals(Byte.class)) {
        if (value instanceof Byte)
          return value;
        else if (value instanceof String string)
          return Byte.parseByte(string);
        else
          return narrowToIntegral(asNumber(value, "BYTE", property), Byte.MIN_VALUE, Byte.MAX_VALUE, "BYTE", property).byteValue();

      } else if (targetClass.equals(Short.TYPE) || targetClass.equals(Short.class)) {
        if (value instanceof Short)
          return value;
        else if (value instanceof String string)
          return string.isEmpty() ? emptyNumericString((short) 0, "SHORT", property) : Short.parseShort(string);
        else
          return narrowToIntegral(asNumber(value, "SHORT", property), Short.MIN_VALUE, Short.MAX_VALUE, "SHORT", property).shortValue();

      } else if (targetClass.equals(Integer.TYPE) || targetClass.equals(Integer.class)) {
        if (value instanceof Integer)
          return value;
        else if (value instanceof String string)
          return string.isEmpty() ? emptyNumericString(0, "INTEGER", property) : Integer.parseInt(string);
        else
          return narrowToIntegral(asNumber(value, "INTEGER", property), Integer.MIN_VALUE, Integer.MAX_VALUE, "INTEGER", property).intValue();

      } else if (targetClass.equals(Long.TYPE) || targetClass.equals(Long.class)) {
        if (value instanceof Long)
          return value;
        else if (value instanceof String string)
          return string.isEmpty() ? emptyNumericString(0L, "LONG", property) : Long.parseLong(string);
        else if (DateUtils.isDate(value))
          return DateUtils.dateTimeToTimestamp(value, ChronoUnit.MILLIS);
        else
          return narrowToLong(asNumber(value, "LONG", property), property);

      } else if (targetClass.equals(Float.TYPE) || targetClass.equals(Float.class)) {
        if (value instanceof Float)
          return value;
        else if (value instanceof String string)
          return string.isEmpty() ? emptyNumericString(0f, "FLOAT", property) : parseFloat(string);
        else
          return narrowToFloat(asNumber(value, "FLOAT", property), property);

      } else if (targetClass.equals(BigDecimal.class)) {
        if (value instanceof String string)
          // within the width a decimal is read at: a NumberFormatException, like any other text that is no decimal (see NumberUtils)
          return NumberUtils.parseBoundedDecimal(string);
        else if (value instanceof Number)
          return new BigDecimal(value.toString());
        else if (value instanceof Boolean)
          // no DECIMAL value, as a boolean has none for the other numeric types: kept as it came, it was ordered against a DECIMAL by the
          // name of its class, so a scan answered every row for "dec > true" where the index lookup answered none (issue #12936)
          return asNumber(value, "DECIMAL", property);

      } else if (targetClass.equals(Double.TYPE) || targetClass.equals(Double.class)) {
        if (value instanceof Double)
          return value;
        else if (value instanceof String string)
          return string.isEmpty() ? emptyNumericString(0d, "DOUBLE", property) : parseDouble(string);
        else if (value instanceof Float float1)
          // The primitive widening would carry the float's rounding error into the double; widenFloat re-reads its
          // decimal instead, and skips the round-trip where it provably cannot matter (issue #7609).
          return widenFloat(float1);
        else
          return narrowToDouble(asNumber(value, "DOUBLE", property), property);

      } else if (targetClass.equals(Boolean.TYPE) || targetClass.equals(Boolean.class)) {
        if (value instanceof Boolean)
          return value;
        else if (value instanceof String string) {
          if ("true".equalsIgnoreCase(string))
            return Boolean.TRUE;
          else if ("false".equalsIgnoreCase(string))
            return Boolean.FALSE;
          throw new IllegalArgumentException("Value is not boolean. Expected true or false but received '" + value + "'");
        } else if (value instanceof Number number)
          // 0 is false and anything else is true, as documented: intValue() truncated 0.5 to 0 and kept only the low
          // 32 bits of a LONG, so 0.5 and 4294967296 were stored as false (issue #9027)
          return !isZero(number, property);
        if (property != null)
          throw inconvertible(value, "BOOLEAN", property);

      } else if (Set.class.isAssignableFrom(targetClass)) {
        // The caller specifically wants a Set.  If the value is a collection
        // we will add all of the items in the collection to a set.  Otherwise
        // we will create a singleton set with only the value in it. The singleton is MUTABLE, like the collection
        // copy: the result is stored as the property value, and callers append to it in place (issue #7777).
        if (value instanceof Collection<?> collection) {
          final Set<Object> set = new HashSet<Object>(collection);
          return set;
        } else if (isPrimitiveNumberArray(value)) {
          return new HashSet<Object>(primitiveArrayToList(value));
        } else {
          final Set<Object> set = new HashSet<>(2);
          set.add(value);
          return set;
        }

      } else if (List.class.isAssignableFrom(targetClass)) {
        // The caller specifically wants a List.  If the value is a collection
        // we will add all of the items in the collection to a List.  Otherwise
        // we will create a singleton List with only the value in it.
        // The singleton is MUTABLE, like the collection copy: a scalar written to a declared LIST property is stored as
        // this list, and MutableDocument.newEmbeddedDocument() appends to it in place (issue #7777).
        if (value instanceof Collection<?> collection) {
          final List<Object> list = new ArrayList<Object>(collection);
          return list;
        } else if (isPrimitiveNumberArray(value)) {
          // A primitive array (e.g. a JSON array parameter parsed to long[]/double[]) is the elements of the list, not one element (issue #9002)
          return primitiveArrayToList(value);
        } else {
          final List<Object> list = new ArrayList<>(1);
          list.add(value);
          return list;
        }

      } else if (targetClass.equals(Collection.class)) {
        // The caller specifically wants a Collection of any type.
        // we will return a list if the value is a collection or
        // a singleton set if the value is not a collection (mutable, see issue #7777).
        if (value instanceof Collection<?> collection) {
          final List<Object> set = new ArrayList<Object>(collection);
          return set;
        } else if (isPrimitiveNumberArray(value)) {
          return primitiveArrayToList(value);
        } else {
          final Set<Object> set = new HashSet<>(2);
          set.add(value);
          return set;
        }

      } else if (targetClass.equals(EmbeddedDocument.class)) {
        if (value instanceof Map map) {
          final DocumentType embeddedType = database.getSchema().getType((String) map.get("@type"));
          return new MutableEmbeddedDocument(database, embeddedType, null);
        } else
          throw new IllegalArgumentException(
              "Cannot convert object of type '" + value.getClass().getName() + "' into an EmbeddedDocument");

      } else if (targetClass.equals(OffsetTime.class)) {
        // A time of day keeps its offset; one without (a local time, a local datetime, the text with no offset) is at UTC, and a
        // datetime keeps its time of day, as a DATE keeps the date of one. Anything else is refused below, never kept as it came
        // (issue #12296)
        final Object temporal = TemporalUtil.toCoreJavaType(value);
        switch (temporal) {
        case OffsetTime time -> {
          return time;
        }
        case String text -> {
          return CypherTime.parse(text).getValue();
        }
        case LocalTime time -> {
          return time.atOffset(ZoneOffset.UTC);
        }
        case OffsetDateTime offset -> {
          return offset.toOffsetTime();
        }
        case ZonedDateTime zoned -> {
          return zoned.toOffsetDateTime().toOffsetTime();
        }
        case LocalDateTime local -> {
          return local.toLocalTime().atOffset(ZoneOffset.UTC);
        }
        case Instant instant -> {
          return instant.atOffset(ZoneOffset.UTC).toOffsetTime();
        }
        default -> {
        }
        }
      } else if (targetClass.equals(LocalTime.class)) {
        // The UTC wall clock of a value that carries an offset, as a DATETIME reads one (issue #10489); a datetime keeps its time
        // of day. Anything else is refused below, never kept as it came (issue #12296)
        final Object temporal = TemporalUtil.toCoreJavaType(value);
        switch (temporal) {
        case LocalTime time -> {
          return time;
        }
        case String text -> {
          return utcWallClock(CypherTime.parse(text).getValue());
        }
        case OffsetTime time -> {
          return utcWallClock(time);
        }
        case LocalDateTime local -> {
          return local.toLocalTime();
        }
        case OffsetDateTime offset -> {
          return offset.atZoneSameInstant(ZoneOffset.UTC).toLocalTime();
        }
        case ZonedDateTime zoned -> {
          return zoned.withZoneSameInstant(ZoneOffset.UTC).toLocalTime();
        }
        case Instant instant -> {
          return instant.atOffset(ZoneOffset.UTC).toLocalTime();
        }
        default -> {
        }
        }
      } else if (targetClass.equals(CypherDuration.class)) {
        // Only an amount of time is a duration: a point in time or a time of day is refused below (issue #12296)
        switch (value) {
        case CypherDuration duration -> {
          return duration;
        }
        case String text -> {
          return CypherDuration.parse(text);
        }
        case Duration duration -> {
          return new CypherDuration(0, 0, duration.getSeconds(), duration.getNano());
        }
        case Period period -> {
          return new CypherDuration(period.toTotalMonths(), period.getDays(), 0, 0);
        }
        default -> {
        }
        }
      } else if (targetClass.equals(Date.class)) {
        return convertToDate(database, value, property);
      } else if (targetClass.equals(Calendar.class)) {
        final Calendar cal = Calendar.getInstance();
        cal.setTime(convertToDate(database, value, property));
        return cal;
      } else if (targetClass.equals(LocalDate.class)) {
        if (value instanceof LocalDateTime time)
          return time.toLocalDate();
        else if (value instanceof Instant instant)
          return instant.atOffset(ZoneOffset.UTC).toLocalDate();
        else if (value instanceof ZonedDateTime zoned)
          return zoned.toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
        else if (value instanceof OffsetDateTime offset)
          return offset.toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
        else if (value instanceof Number number)
          return DateUtils.date(database, dateNumberToEpochDays(DateUtils.numberToEpochUnits(number), property), LocalDate.class);
        else if (value instanceof Date date)
          // floorDiv, not '/': see DateUtils.dateToEpochDays. This is the DEFAULT coercion for a DATE column
          // (getJavaImplementation answers LocalDate), so a pre-epoch java.util.Date assigned to an ordinary DATE
          // property used to round to the following day (#7638, found in review).
          return DateUtils.date(database, Math.floorDiv(date.getTime(), DateUtils.MS_IN_A_DAY), LocalDate.class);
        else if (value instanceof Calendar calendar)
          return DateUtils.date(database, Math.floorDiv(calendar.getTimeInMillis(), DateUtils.MS_IN_A_DAY),
              LocalDate.class);
        else if (value instanceof String valueAsString) {
          if (FileUtils.isLong(valueAsString))
            return DateUtils.date(database, dateNumberToEpochDays(Long.parseLong(valueAsString), property), LocalDate.class);
          else
            // The one chain, not a second copy of it: parseDateTimeKeepingWallClock already tries the schema's
            // dateTimeFormat and then its dateFormat before the built-in shapes, which is precisely what this branch
            // used to open-code - and open-coding it is how the two chains drifted apart in the first place, which is
            // half of what issue #8090 was. A DATE column fed a full timestamp keeps the date part rather than being
            // emptied, and the wall clock is the right reading of an offset here: a LocalDate has no zone, so the day
            // written is the day meant.
            // Note the contract change when there is no database and so no schema pattern to try: this branch used to
            // fall off the end and answer the ORIGINAL String when its string-length guess matched nothing, where it
            // now refuses like every other datetime target. No caller in the reactor sees it - BaseDocument.getLocalDate
            // goes through convertOrNull - but Type.convert is public, so an outside caller relying on the silent
            // pass-through gets an IllegalArgumentException.
            return DateUtils.parseDateTimeKeepingWallClock(database, valueAsString).toLocalDate();
        }
      } else if (targetClass.equals(LocalDateTime.class)) {
        if (value instanceof LocalDateTime time) {
          if (property != null)
            return truncateToPropertyPrecision(time, property);
        } else if (value instanceof Number number) {
          // a DATE held as a LocalDateTime reads a number as the day every other implementation of it reads (issues #10910,
          // #11025)
          if (isDateProperty(property))
            return dateNumberToLocalDateTime(DateUtils.numberToEpochUnits(number));
          // epoch MILLIS of a DATETIME, not the day count DateUtils.date() reads (issue #9324), truncated to the precision the column
          // declares as every other value is, so the value held in memory is the one the column stores (issue #15235)
          return truncateToPropertyPrecision(DateUtils.localDateTimeFromEpochMillis(DateUtils.numberToEpochUnits(number)), property);
        } else if (value instanceof LocalDate date) {
          return truncateToPropertyPrecision(date.atStartOfDay(), property);
        } else if (value instanceof Instant instant) {
          // the moment as the stored value reads back (UTC wall clock, as the Date and Number branches do), so an
          // equality lookup agrees with the ordering path and with the index key
          return truncateToPropertyPrecision(LocalDateTime.ofInstant(instant, ZoneOffset.UTC), property);
        } else if (value instanceof ZonedDateTime zoned) {
          return truncateToPropertyPrecision(LocalDateTime.ofInstant(zoned.toInstant(), ZoneOffset.UTC), property);
        } else if (value instanceof OffsetDateTime offset) {
          return truncateToPropertyPrecision(LocalDateTime.ofInstant(offset.toInstant(), ZoneOffset.UTC), property);
        } else if (value instanceof Date date)
          return DateUtils.dateTime(database, date.getTime(), ChronoUnit.MILLIS, LocalDateTime.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        else if (value instanceof Calendar calendar)
          return DateUtils.dateTime(database, calendar.getTimeInMillis(), ChronoUnit.MILLIS, LocalDateTime.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        else if (value instanceof String valueAsString) {
          if (!FileUtils.isLong(valueAsString))
            // DateUtils.parseDateTime(), not a private copy of its fallback chain: this branch used to carry its own
            // and the two drifted apart, so a literal the bulk GraphBatch path accepted was rejected here (and vice
            // versa). The shared chain also brings the SQL-timestamp spelling with a fractional second, which no
            // format on either side accepted - and, because the exception it threw was not an IllegalArgumentException,
            // the blanket handler below turned that rejection into a silently stored NULL (issue #8090).
            //
            // Truncated to the declared precision exactly as the LocalDateTime branch above truncates, so that a
            // literal carrying more digits than the column holds reads back the same before and after a reload
            // instead of keeping digits the serializer is about to drop.
            //
            // ...AsUtc: the instant an offset-bearing string names is stored the way the same instant typed as an
            // OffsetDateTime / ZonedDateTime is (the branches above), so HTTP, SQL, Bolt and Java write one value for one
            // instant (issue #10489). The Z Cypher's datetime() renders itself with is UTC, so
            // `SET n.t = datetime('2026-01-01T00:00:00')` still reads back 00:00 (issue #4125), and an offset-less string
            // keeps its wall clock. Not the bulk path's rebasing onto the database's zone: a LocalDateTime is a UTC wall clock.
            return truncateToPropertyPrecision(DateUtils.parseDateTime(database, valueAsString), property);
        }
      } else if (targetClass.equals(ZonedDateTime.class)) {
        if (value instanceof ZonedDateTime time) {
          if (property != null)
            return truncateToPropertyPrecision(time, property);
        } else if (value instanceof LocalDateTime local)
          return truncateToPropertyPrecision(local.atZone(ZoneOffset.UTC), property);
        else if (value instanceof LocalDate date)
          return truncateToPropertyPrecision(date.atStartOfDay(ZoneOffset.UTC), property);
        else if (value instanceof OffsetDateTime offset)
          return truncateToPropertyPrecision(offset.toZonedDateTime(), property);
        else if (value instanceof Instant instant)
          return truncateToPropertyPrecision(instant.atZone(ZoneOffset.UTC), property);
        else if (value instanceof Number number)
          return DateUtils.dateTime(database, DateUtils.numberToEpochUnits(number), ChronoUnit.MILLIS, ZonedDateTime.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        else if (value instanceof Date date)
          return DateUtils.dateTime(database, date.getTime(), ChronoUnit.MILLIS, ZonedDateTime.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        else if (value instanceof Calendar calendar)
          return DateUtils.dateTime(database, calendar.getTimeInMillis(), ChronoUnit.MILLIS, ZonedDateTime.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        if (value instanceof String valueAsString) {
          if (!FileUtils.isLong(valueAsString))
            // parseZonedDateTime keeps an offset the input carries rather than dropping it, so the same moment
            // denotes the same instant whether it arrives ISO- or space-separated, and anchors an offset-free input
            // to the database's zone. Before issue #8090 this branch answered NULL for every string: the schema
            // patterns it tried carry no zone, so a ZonedDateTime could never be resolved from one.
            if (property != null && property.getType() == ZONED_DATETIME) {
              // The declared type keeps the zone the text names, a region included (issue #8572)
              try {
                return CypherDateTime.parse(valueAsString).getValue();
              } catch (final TemporalUtil.InvalidTemporalTextException e) {
                // An offset the zone does not have there: the general parse would keep the zone and replace the offset,
                // storing another instant than the text states (issue #12298)
                throw new IllegalArgumentException(e.getMessage(), e);
              } catch (final RuntimeException e) {
                // not Cypher datetime text: the general parse below decides
              }
            }
            try {
              // The general parse keeps the zone of a text that names one and treats its offset as a preference: a
              // contradiction is refused here too (issue #12298)
              return truncateToPropertyPrecision(
                  TemporalUtil.requireOffsetMatchesZone(valueAsString, DateUtils.parseZonedDateTime(database, valueAsString)), property);
            } catch (final TemporalUtil.InvalidTemporalTextException e) {
              throw new IllegalArgumentException(e.getMessage(), e);
            }
        }
      } else if (targetClass.equals(Instant.class)) {
        switch (value) {
        case Instant instant -> {
          if (property != null)
            return truncateToPropertyPrecision(instant, property);
        }
        case Number number -> {
          return DateUtils.dateTime(database, DateUtils.numberToEpochUnits(number), ChronoUnit.MILLIS, Instant.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        }
        case Date date -> {
          return DateUtils.dateTime(database, date.getTime(), ChronoUnit.MILLIS, Instant.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        }
        case Calendar calendar -> {
          return DateUtils.dateTime(database, calendar.getTimeInMillis(), ChronoUnit.MILLIS, Instant.class,
              property != null ? DateUtils.getPrecisionFromType(property.getType()) : ChronoUnit.MILLIS);
        }
        case LocalDateTime local -> {
          return truncateToPropertyPrecision(local.toInstant(ZoneOffset.UTC), property);
        }
        case LocalDate date -> {
          return truncateToPropertyPrecision(date.atStartOfDay().toInstant(ZoneOffset.UTC), property);
        }
        case ZonedDateTime zoned -> {
          return truncateToPropertyPrecision(zoned.toInstant(), property);
        }
        case OffsetDateTime offset -> {
          return truncateToPropertyPrecision(offset.toInstant(), property);
        }
        case String valueAsString -> {
          // This branch had no String case at all, so `arcadedb.dateTimeImplementation=java.time.Instant` left a
          // datetime literal in the record as the raw String it arrived as. It now goes through the same shared
          // chain as every other datetime target (issue #8090).
          //
          // An all-digits string is left to the end of the method, which refuses it for a declared property: it is as likely
          // a compact date (yyyyMMdd, a year) as an epoch count, and guessing turns a loud failure into a wrong instant (#9110).
          if (!FileUtils.isLong(valueAsString)) {
            // parseZonedDateTime, not parseDateTime().atZone(): an Instant IS an instant, so an offset the value
            // carries has to survive. The wall-clock chain drops it - deliberately, for LocalDateTime (issue #4125) -
            // and re-anchoring what is left to the database's zone lands on a different moment than the value named.
            final Instant parsed = DateUtils.parseZonedDateTime(database, valueAsString).toInstant();
            return truncateToPropertyPrecision(parsed, property);
          }
        }
        default -> {
        }
        }
      } else if (targetClass.equals(Identifiable.class) || targetClass.equals(RID.class)) {
        // A map is no link, even with one entry: only {'@rid': #1:0}, the map form of a reference, names a record (issue #14486)
        if (property != null && value instanceof Map<?, ?> map && !(map.size() == 1 && map.containsKey(Property.RID_PROPERTY)))
          throw inconvertible(value, "LINK", property);
        if (MultiValue.isMultiValue(value)) {
          final List<Identifiable> result = new ArrayList<>();
          for (final Object o : MultiValue.getMultiValueIterable(value)) {
            if (o instanceof Identifiable identifiable) {
              result.add(identifiable);
            } else if (o instanceof Result resultObj && resultObj.isElement()) {
              // Extract the document from Result object
              result.add((Identifiable) resultObj.getElement().get());
            } else if (o instanceof String string) {
              try {
                result.add(RID.create(database, string));
              } catch (final Exception e) {
                if (property != null)
                  throw inconvertible(o, "LINK", property, e);
                LogManager.instance()
                    .log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, o, targetClass);
              }
            } else if (property != null)
              // a member that is no link cannot be dropped: the result would silently be a different value (issue #9015)
              throw inconvertible(o, "LINK", property);
          }
          // If the property type is LINK (not LIST) and we have a single-element list, unwrap it
          if (property != null && property.getType() == LINK && result.size() == 1) {
            return result.get(0);
          }
          // an empty or multi-valued collection cannot be the single link a LINK property holds (issue #9015)
          if (property != null && property.getType() == LINK)
            throw inconvertible(value, "LINK", property);
          return result;
        } else if (value instanceof String string) {
          try {
            return RID.create(database, string);
          } catch (final Exception e) {
            LogManager.instance()
                .log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
          }
        }
      }
    } catch (final IllegalArgumentException e) {
      // PASS THROUGH
      throw e;
    } catch (final ClassCastException e) {
      LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
      // a value of a shape the target cannot take, reaching a cast the branches above did not guard: a write refuses,
      // never answering NULL for a non-null input (issue #9014). Without a declared property this is the plain public
      // conversion, which keeps answering null for it.
      if (property == null)
        return null;
      throw inconvertible(value, targetClass.getSimpleName(), property, e);
    } catch (final DateTimeException e) {
      // A date/time value that cannot be parsed must fail the write, not empty the column. This is the date/time
      // family's equivalent of the NumberFormatException the arm above already lets through, and it was the reason a
      // well-formed INSERT could report success while storing NULL: DateTimeParseException extends DateTimeException
      // -> RuntimeException, not IllegalArgumentException, so it missed the pass-through arm and landed in the
      // blanket one below, where the only trace left was a Level.FINE line that is off by default (issue #8090).
      //
      // ParseException is deliberately NOT caught here: the SimpleDateFormat paths now report a non-match by
      // answering null through parseFully(), so nothing under this try can raise one, and naming it would suggest
      // a path that no longer exists.
      //
      // The arm spans the whole try, since the date branches are scattered through it and wrapping each one would
      // put six copies of this decision in the file. What makes that safe is the target, not the position: only a
      // DATE/TIME target refuses. A DateTimeException raised by some future non-date branch for an unrelated reason
      // keeps the answer it would have had, rather than being escalated to a refusal by an arm it merely passed
      // under.
      if (!isDateTimeTarget(targetClass)) {
        LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
        return null;
      }

      throw new IllegalArgumentException(
          "Error in conversion of value '" + value + "' to type '" + targetClass.getSimpleName() + "': " + e.getMessage(), e);
    } catch (final Exception e) {
      LogManager.instance().log(Type.class, Level.FINE, "Error in conversion of value '%s' to type '%s'", e, value, targetClass);
      // a write to a declared property never stores NULL for a value it could not convert (issue #9014)
      if (property != null)
        throw inconvertible(value, targetClass.getSimpleName(), property, e);
      return null;
    }

    // No branch had a case for this value. For these targets the property can only hold an instance of the target, so
    // keeping the value as it came stores a type the index and the serializer cannot read back (issue #9015).
    // Without a declared property this is the plain public conversion (the BaseDocument getters, a query comparison),
    // which has always answered the original value
    if (property != null && (mustBeInstanceOfTarget(targetClass) || targetClass.equals(Identifiable.class))
        && !targetClass.isInstance(value))
      throw inconvertible(value, targetClass.getSimpleName(), property);

    return value;
  }

  /**
   * A refusal, for a declared property, of a value the target cannot take: a shape it has no case for (a list for an
   * INTEGER, a boolean for a DECIMAL) or a content it cannot hold (an empty string, a number out of range, NaN). Only
   * a refusal of this kind is kept by {@link #convertOrKeep(Database, Object, Class, Property)}, which reads records it
   * did not write, while a WRITE through {@code convert()} fails with it (issue #9110). It is raised only when a
   * property is declared, so {@link #convertIndexKeyOrNull} never sees it.
   */
  private static final class InconvertibleValueException extends IllegalArgumentException {
    InconvertibleValueException(final String message, final Throwable cause) {
      super(message, cause);
    }
  }

  /** An empty string is no number for a declared property, but the plain conversion has always read it as zero. */
  private static <T extends Number> T emptyNumericString(final T zero, final String targetType, final Property property) {
    if (property != null)
      throw inconvertible("", targetType, property);
    return zero;
  }

  private static String forProperty(final Property property) {
    return property != null ? " for property '" + property.getName() + "'" : "";
  }

  private static InconvertibleValueException inconvertible(final Object value, final String targetType, final Property property) {
    return inconvertible(value, targetType, property, null);
  }

  private static InconvertibleValueException inconvertible(final Object value, final String targetType, final Property property,
      final Throwable cause) {
    // only the class of an array, a collection or a map: its text can be as large as the value, or just an identity hash
    if (value == null)
      return new InconvertibleValueException("A null element cannot be converted to type " + targetType + forProperty(property), cause);
    final String text = value.getClass().isArray() || value instanceof Collection || value instanceof Map ? null : value.toString();
    final String shown = text == null ? "" : "'" + (text.length() > 100 ? text.substring(0, 100) + "..." : text) + "' ";
    return new InconvertibleValueException(
        "Value " + shown + "of type " + value.getClass().getSimpleName() + " cannot be converted to type " + targetType //
            + forProperty(property), cause);
  }

  private static Number asNumber(final Object value, final String targetType, final Property property) {
    if (value instanceof Number number)
      return number;
    if (property == null)
      // the plain public conversion answers null for it, through the ClassCastException handler
      return (Number) value;
    throw inconvertible(value, targetType, property);
  }

  /**
   * An ARRAY_OF_* property is one of these too (issue #10938): a scalar, a string or a map kept as it came was stored, then
   * refused by a vector index that existed when it was written, and skipped by one built over it later.
   */
  private static boolean mustBeInstanceOfTarget(final Class<?> targetClass) {
    return targetClass.equals(BigDecimal.class) || targetClass.equals(LocalDate.class) || targetClass.equals(LocalDateTime.class)
        || targetClass.equals(ZonedDateTime.class) || targetClass.equals(Instant.class) || targetClass.equals(byte[].class)
        || targetClass.equals(OffsetTime.class) || targetClass.equals(LocalTime.class) || targetClass.equals(CypherDuration.class)
        || isArrayOfNumbers(targetClass);
  }

  /** The class of an ARRAY_OF_SHORTS, ARRAY_OF_INTEGERS, ARRAY_OF_LONGS, ARRAY_OF_FLOATS or ARRAY_OF_DOUBLES value. */
  private static boolean isArrayOfNumbers(final Class<?> targetClass) {
    return targetClass == float[].class || targetClass == double[].class || targetClass == int[].class || targetClass == long[].class
        || targetClass == short[].class;
  }

  private static long[] toLongArray(final Object value) {
    if (value instanceof int[] src) {
      final long[] array = new long[src.length];
      for (int i = 0; i < src.length; i++)
        array[i] = src[i];
      return array;
    }
    final short[] src = (short[]) value;
    final long[] array = new long[src.length];
    for (int i = 0; i < src.length; i++)
      array[i] = src[i];
    return array;
  }

  /**
   * Parses a FLOAT from text, accepting the {@link NonFiniteNumbers} markers the JSON writers use for a non-finite
   * number besides what {@link Float#parseFloat} takes. {@code Float.parseFloat} already reads {@code NaN} and
   * {@code Infinity} but refuses {@code PosInfinity}/{@code NegInfinity}, so a FLOAT the server wrote as one of them
   * could not be read back by the remote client, nor a LIST OF FLOAT holding one (issue #10899).
   */
  private static float parseFloat(final String text) {
    final Double marker = NonFiniteNumbers.decode(text);
    return marker != null ? marker.floatValue() : Float.parseFloat(text);
  }

  /** The DOUBLE twin of {@link #parseFloat(String)} (issue #10899). */
  private static double parseDouble(final String text) {
    final Double marker = NonFiniteNumbers.decode(text);
    return marker != null ? marker : Double.parseDouble(text);
  }

  /** A finite number that overflows to an infinity is refused for a declared FLOAT (issue #9110, as #9024 for LONG). */
  private static float narrowToFloat(final Number value, final Property property) {
    final float result = value.floatValue();
    if (property != null && Float.isInfinite(result) && !isInfinite(value))
      throw new ValueOutOfRangeException("Value '" + value + "' is out of range for type FLOAT" + forProperty(property));
    return result;
  }

  /** The primitive form of {@link #narrowToFloat(Number, Property)}, for an ARRAY_OF_FLOATS item: no boxing per item. */
  private static float narrowToFloat(final double value, final Property property) {
    final float result = (float) value;
    if (property != null && Float.isInfinite(result) && !Double.isInfinite(value))
      throw new ValueOutOfRangeException("Value '" + value + "' is out of range for type FLOAT" + forProperty(property));
    return result;
  }

  private static double narrowToDouble(final Number value, final Property property) {
    final double result = value.doubleValue();
    if (property != null && Double.isInfinite(result) && !isInfinite(value))
      throw new ValueOutOfRangeException("Value '" + value + "' is out of range for type DOUBLE" + forProperty(property));
    return result;
  }

  private static boolean isInfinite(final Number value) {
    return value instanceof Double d && d.isInfinite() || value instanceof Float f && f.isInfinite();
  }

  /**
   * The BOOLEAN reading of a number, the one {@code convert(..., Boolean.class)} applies: 0 is false and every other
   * number true, compared by the number's own type (never {@code intValue()}, which keeps the low 32 bits of a LONG and
   * truncates the fraction of a DOUBLE), NaN is false. Every other reader of a number as a boolean shares it, so the same
   * number answers alike whichever way it is asked (issue #15241).
   */
  public static boolean isNonZero(final Number number) {
    return !isZero(number, null);
  }

  private static boolean isZero(final Number number, final Property property) {
    if (isNaN(number)) {
      if (property == null)
        // the plain conversion always answered false for it (NaN.intValue() is 0)
        return true;
      throw new InconvertibleValueException(
          "Value '" + number + "' is NaN and cannot be converted to type BOOLEAN" + forProperty(property), null);
    }
    return switch (number) {
      case BigDecimal bigDecimal -> bigDecimal.signum() == 0;
      case BigInteger bigInteger -> bigInteger.signum() == 0;
      case Double doubleValue -> doubleValue == 0d;
      case Float floatValue -> floatValue == 0f;
      default -> number.longValue() == 0L;
    };
  }

  /**
   * The LONG counterpart of {@link #narrowToIntegral(Number, long, long, String, Property)}: LONG has no narrower range,
   * but a {@link BigInteger}, a {@link BigDecimal}, a {@link Double} or a {@link Float} can still be outside the 64-bit
   * one, where {@code longValue()} wraps (the first two) or saturates (the others) without a word (issue #9024).
   * <p>
   * The range is only enforced for a declared property: the plain public conversion (a getter, a query comparison, an
   * index lookup by a literal) keeps clamping, as it always did.
   */
  private static long narrowToLong(final Number value, final Property property) {
    if (value instanceof Integer || value instanceof Short || value instanceof Byte)
      return value.longValue();

    if (isNaN(value)) {
      final String message = "Value '" + value + "' is NaN and cannot be converted to type LONG" + forProperty(property);
      throw property != null ? new InconvertibleValueException(message, null) : new IllegalArgumentException(message);
    }

    if (property == null)
      // the range is only enforced for a declared property: the plain conversion keeps clamping
      return value.longValue();

    if (isBeyondLongRange(value))
      throw new ValueOutOfRangeException(
          "Value '" + value + "' is out of range for type LONG (" + Long.MIN_VALUE + " to " + Long.MAX_VALUE + ")" //
              + forProperty(property));

    return value.longValue();
  }

  /**
   * Whether {@code value} lies outside the 64-bit range, where {@link Number#longValue()} wraps a {@link BigInteger} or a
   * {@link BigDecimal} to its low 64 bits and saturates a {@link Double} or a {@link Float}. The fraction of a decimal is
   * discarded, so 9223372036854775807.5 is still {@link Long#MAX_VALUE} and 2^63 is the first value beyond it. {@code NaN}
   * is not beyond the range: it has no place in it, and each caller decides what it answers for it. The one rule of the
   * LONG range check of a property, of the integral narrowing and of {@code convert('LONG')} (issue #13029).
   */
  public static boolean isBeyondLongRange(final Number value) {
    return switch (value) {
      case BigDecimal bigDecimal -> bigDecimal.compareTo(LONG_BEYOND_MAX_DECIMAL) >= 0 || bigDecimal.compareTo(LONG_BEYOND_MIN_DECIMAL) <= 0;
      case BigInteger bigInteger -> bigInteger.compareTo(LONG_MAX_INTEGER) > 0 || bigInteger.compareTo(LONG_MIN_INTEGER) < 0;
      // longValue() SATURATES THESE TWO; 2^63 IS THE FIRST DOUBLE ABOVE THE RANGE, -2^63 IS EXACTLY Long.MIN_VALUE
      case Double doubleValue -> doubleValue >= 0x1p63 || doubleValue < -0x1p63;
      case Float floatValue -> floatValue >= 0x1p63f || floatValue < -0x1p63f;
      case null, default -> false;
    };
  }

  /**
   * True when {@code value} is a {@link Double} or {@link Float} holding {@code NaN}. Per the JLS narrowing-
   * conversion rules {@code Double.NaN.longValue()}/{@code Float.NaN.longValue()} return {@code 0}, which is
   * in-range for every integral target type, so every narrowing path (not just {@link #narrowToIntegral}) must
   * check this explicitly instead of trusting the range check to catch it (issue #5970).
   */
  private static boolean isNaN(final Number value) {
    return (value instanceof Double doubleValue && doubleValue.isNaN()) || (value instanceof Float floatValue && floatValue.isNaN());
  }

  /**
   * Casts {@code item} to {@link Number}, rejecting a {@code null} element with a clear message
   * instead of letting it NPE deep inside a {@code float}/{@code double} narrowing conversion
   * (issue #6061 code review follow-up, sibling of the {@code null} guard added to
   * {@link #narrowToIntegral}: a {@code List} containing a {@code null} element, e.g. sent for an
   * {@code ARRAY_OF_FLOATS}/{@code ARRAY_OF_DOUBLES} property, previously NPE'd on {@code
   * ((Number) item).floatValue()} instead of raising a clean validation error).
   */
  private static Number requireNonNullNumber(final Object item, final String targetType, final Property property) {
    if (item == null)
      throw new IllegalArgumentException(
          "A null element cannot be converted to " + targetType //
              + (property != null ? " for property '" + property.getName() + "'" : ""));
    return (Number) item;
  }

  /**
   * Range-checks {@code value} before narrowing it to a smaller integral type ({@code BYTE}, {@code SHORT} or
   * {@code INTEGER}). Narrowing with a plain {@code .intValue()}/{@code .shortValue()}/{@code .byteValue()} wraps
   * two's-complement on overflow instead of rejecting - {@code 3000000000L} silently became {@code -1294967296} -
   * which corrupts the stored value without any error (issue #5905).
   * <p>
   * The comparison is done in {@code long}, so a {@link Double}/{@link Float} outside the long range (including
   * {@code Infinity}) is caught via the saturating conversion {@link Number#longValue()} already performs. A
   * {@link BigDecimal}/{@link BigInteger} can exceed even the long range, where {@code longValue()} truncates bits
   * instead of saturating, so those two types are range-checked directly against {@code long} bounds first.
   * <p>
   * {@code NaN} needs its own guard: per the JLS narrowing-conversion rules {@code Double.NaN.longValue()}/
   * {@code Float.NaN.longValue()} return {@code 0}, which is in-range for every target type and would otherwise
   * slip through the range check as a silent {@code 0} (issue #5970).
   * <p>
   * {@code value} can be {@code null} here: every {@code Collection -> byte[]/short[]/int[]/long[]} branch in
   * {@link #convert} passes a raw {@code (Number) item} cast from the source collection, and a {@code null}
   * element casts cleanly, so without this guard a {@code List} containing {@code null} (e.g. sent for a
   * BINARY/ARRAY_OF_* property) would NPE on {@code value.longValue()} below instead of raising a clean
   * validation error (issue #6061 code review follow-up).
   */
  private static Number narrowToIntegral(final Number value, final long min, final long max, final String targetType,
      final Property property) {
    if (value == null)
      throw new IllegalArgumentException(
          "A null element cannot be converted to " + targetType //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    if (isNaN(value))
      throw new IllegalArgumentException(
          "Value '" + value + "' is NaN and cannot be converted to type " + targetType //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    // A BIG NUMBER BEYOND THE 64-BIT RANGE IS OUT OF EVERY INTEGRAL RANGE, LONG'S INCLUDED: CLAMPING IT TO Long.MAX_VALUE
    // PASSED THE LONG CHECK BELOW AND STORED EVERY SUCH ELEMENT AS THE SAME NUMBER (issue #10756)
    final boolean beyondLong = isBeyondLongRange(value);
    final long longValue = value.longValue();

    if (beyondLong || longValue < min || longValue > max)
      throw new ValueOutOfRangeException(
          "Value '" + value + "' is out of range for type " + targetType + " (" + min + " to " + max + ")" //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    return longValue;
  }

  /**
   * Primitive-typed sibling of {@link #narrowToIntegral(Number, long, long, String, Property)}, used by the
   * {@code double[]}/{@code float[]}/{@code long[]} array-narrowing branches of {@link #convert} so a large
   * source array is range/NaN-checked without boxing every element into a {@link Double}/{@link Float}/{@link Long}
   * just to unbox it back out again. {@code BigDecimal}/{@code BigInteger} cannot appear in a primitive array, so
   * unlike the {@code Number} overload this needs no special-casing for either.
   */
  private static long narrowToIntegral(final double value, final long min, final long max, final String targetType, final Property property) {
    if (Double.isNaN(value))
      throw new IllegalArgumentException(
          "Value '" + value + "' is NaN and cannot be converted to type " + targetType //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    // THE CAST SATURATES: 2^63 IS THE FIRST DOUBLE ABOVE THE LONG RANGE, -2^63 IS EXACTLY Long.MIN_VALUE
    final long longValue = (long) value;
    if (value >= 0x1p63 || value < -0x1p63 || longValue < min || longValue > max)
      throw new ValueOutOfRangeException(
          "Value '" + value + "' is out of range for type " + targetType + " (" + min + " to " + max + ")" //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    return longValue;
  }

  /** See {@link #narrowToIntegral(double, long, long, String, Property)}. */
  private static long narrowToIntegral(final float value, final long min, final long max, final String targetType, final Property property) {
    if (Float.isNaN(value))
      throw new IllegalArgumentException(
          "Value '" + value + "' is NaN and cannot be converted to type " + targetType //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    final long longValue = (long) value;
    if (value >= 0x1p63f || value < -0x1p63f || longValue < min || longValue > max)
      throw new ValueOutOfRangeException(
          "Value '" + value + "' is out of range for type " + targetType + " (" + min + " to " + max + ")" //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    return longValue;
  }

  /**
   * See {@link #narrowToIntegral(double, long, long, String, Property)}. No NaN check: a {@code long} cannot hold
   * one.
   */
  private static long narrowToIntegral(final long value, final long min, final long max, final String targetType, final Property property) {
    if (value < min || value > max)
      throw new ValueOutOfRangeException(
          "Value '" + value + "' is out of range for type " + targetType + " (" + min + " to " + max + ")" //
              + (property != null ? " for property '" + property.getName() + "'" : ""));

    return value;
  }

  /**
   * Adds two integral values exactly. On {@code long} overflow the result is widened to a {@link BigDecimal}, the same
   * way an {@code int} sum is widened to {@code long}, instead of silently wrapping (issue #8974).
   */
  private static Number addExactOrWiden(final long a, final long b) {
    final long sum = a + b;
    // HACKER'S DELIGHT: OVERFLOW HAPPENS ONLY WHEN BOTH OPERANDS HAVE THE SIGN OPPOSITE TO THE RESULT
    if (((a ^ sum) & (b ^ sum)) < 0)
      return BigDecimal.valueOf(a).add(BigDecimal.valueOf(b));
    return sum;
  }

  public static Number increment(final Number a, final Number b) {
    if (a == null || b == null)
      throw new IllegalArgumentException("Cannot increment a null value");

    // A BYTE has no case of its own below: widen it to SHORT so that it combines like any other integral type (issue #9281)
    if (a instanceof Byte || b instanceof Byte)
      return increment(a instanceof Byte ? Short.valueOf(a.shortValue()) : a, b instanceof Byte ? Short.valueOf(b.shortValue()) : b);

    switch (a) {
    case Integer i -> {
      switch (b) {
      case Integer integer -> {
        try {
          return Math.addExact(a.intValue(), b.intValue());
        } catch (final ArithmeticException e) {
          // SPECIAL CASE: UPGRADE TO LONG
          return (long) a.intValue() + (long) b.intValue();
        }
      }
      case Long l -> {
        return addExactOrWiden(a.intValue(), b.longValue());
      }
      case Short aShort -> {
        try {
          return Math.addExact(a.intValue(), b.shortValue());
        } catch (final ArithmeticException e) {
          // SPECIAL CASE: UPGRADE TO LONG
          return (long) a.intValue() + (long) b.shortValue();
        }
      }
      case Float v -> {
        return a.intValue() + b.floatValue();
      }
      case Double v -> {
        return a.intValue() + b.doubleValue();
      }
      case BigDecimal decimal -> {
        return new BigDecimal(a.intValue()).add(decimal);
      }
      default -> {
      }
      }
    }
    case Long l -> {
      switch (b) {
      case Integer i -> {
        return addExactOrWiden(a.longValue(), b.intValue());
      }
      case Long aLong -> {
        return addExactOrWiden(a.longValue(), b.longValue());
      }
      case Short i -> {
        return addExactOrWiden(a.longValue(), b.shortValue());
      }
      case Float v -> {
        return a.longValue() + b.floatValue();
      }
      case Double v -> {
        return a.longValue() + b.doubleValue();
      }
      case BigDecimal decimal -> {
        return new BigDecimal(a.longValue()).add(decimal);
      }
      default -> {
      }
      }
    }
    case Short i -> {
      switch (b) {
      case Integer integer -> {
        try {
          return Math.addExact(a.shortValue(), b.intValue());
        } catch (final ArithmeticException e) {
          // SPECIAL CASE: UPGRADE TO LONG
          return (long) a.shortValue() + (long) b.intValue();
        }
      }
      case Long l -> {
        return addExactOrWiden(a.shortValue(), b.longValue());
      }
      case Short aShort -> {
        // A SHORT + SHORT SUM CAN NEVER OVERFLOW int (MAGNITUDE <= 2 * 32768), SO int ARITHMETIC IS ALWAYS EXACT HERE
        return a.shortValue() + b.shortValue();
      }
      case Float v -> {
        return a.shortValue() + b.floatValue();
      }
      case Double v -> {
        return a.shortValue() + b.doubleValue();
      }
      case BigDecimal decimal -> {
        return new BigDecimal(a.shortValue()).add(decimal);
      }
      default -> {
      }
      }
    }
    case Float v -> {
      switch (b) {
      case Integer i -> {
        return a.floatValue() + b.intValue();
      }
      case Long l -> {
        return a.floatValue() + b.longValue();
      }
      case Short i -> {
        return a.floatValue() + b.shortValue();
      }
      case Float aFloat -> {
        return a.floatValue() + b.floatValue();
      }
      case Double aDouble -> {
        return widenFloat(a.floatValue()) + b.doubleValue();
      }
      case BigDecimal decimal -> {
        return floatToBigDecimal(a.floatValue()).add(decimal);
      }
      default -> {
      }
      }
    }
    case Double v -> {
      switch (b) {
      case Integer i -> {
        return a.doubleValue() + b.intValue();
      }
      case Long l -> {
        return a.doubleValue() + b.longValue();
      }
      case Short i -> {
        return a.doubleValue() + b.shortValue();
      }
      case Float aFloat -> {
        return a.doubleValue() + widenFloat(b.floatValue());
      }
      case Double aDouble -> {
        return a.doubleValue() + b.doubleValue();
      }
      case BigDecimal decimal -> {
        return BigDecimal.valueOf(a.doubleValue()).add(decimal);
      }
      default -> {
      }
      }
    }
    case BigDecimal bigDecimal -> {
      switch (b) {
      case Integer i -> {
        return ((BigDecimal) a).add(new BigDecimal(b.intValue()));
      }
      case Long l -> {
        return ((BigDecimal) a).add(new BigDecimal(b.longValue()));
      }
      case Short i -> {
        return ((BigDecimal) a).add(new BigDecimal(b.shortValue()));
      }
      case Float v -> {
        // A WIDENED long SUM MUST SURVIVE A LATER NaN/INFINITY, WHICH A BigDecimal CANNOT HOLD
        if (!Float.isFinite(b.floatValue()))
          return b.floatValue();
        return ((BigDecimal) a).add(floatToBigDecimal(b.floatValue()));
      }
      case Double v -> {
        if (!Double.isFinite(b.doubleValue()))
          return b.doubleValue();
        return ((BigDecimal) a).add(BigDecimal.valueOf(b.doubleValue()));
      }
      case BigDecimal decimal -> {
        return ((BigDecimal) a).add(decimal);
      }
      default -> {
      }
      }
    }
    default -> {
    }
    }

    throw new IllegalArgumentException(
        "Cannot increment value '" + a + "' (" + a.getClass() + ") with '" + b + "' (" + b.getClass() + ")");
  }

  public static Number decrement(final Number a, final Number b) {
    if (a == null || b == null)
      throw new IllegalArgumentException("Cannot decrement a null value");

    // A BYTE has no case of its own below: widen it to SHORT so that it combines like any other integral type (issue #9281)
    if (a instanceof Byte || b instanceof Byte)
      return decrement(a instanceof Byte ? Short.valueOf(a.shortValue()) : a, b instanceof Byte ? Short.valueOf(b.shortValue()) : b);

    switch (a) {
    case Integer i -> {
      switch (b) {
      case Integer integer -> {
        try {
          return Math.subtractExact(a.intValue(), b.intValue());
        } catch (final ArithmeticException e) {
          // SPECIAL CASE: UPGRADE TO LONG
          return (long) a.intValue() - (long) b.intValue();
        }
      }
      case Long l -> {
        return a.intValue() - b.longValue();
      }
      case Short aShort -> {
        try {
          return Math.subtractExact(a.intValue(), b.shortValue());
        } catch (final ArithmeticException e) {
          // SPECIAL CASE: UPGRADE TO LONG
          return (long) a.intValue() - (long) b.shortValue();
        }
      }
      case Float v -> {
        return a.intValue() - b.floatValue();
      }
      case Double v -> {
        return a.intValue() - b.doubleValue();
      }
      case BigDecimal decimal -> {
        return new BigDecimal(a.intValue()).subtract(decimal);
      }
      default -> {
      }
      }
    }
    case Long l -> {
      switch (b) {
      case Integer i -> {
        return a.longValue() - b.intValue();
      }
      case Long aLong -> {
        return a.longValue() - b.longValue();
      }
      case Short i -> {
        return a.longValue() - b.shortValue();
      }
      case Float v -> {
        return a.longValue() - b.floatValue();
      }
      case Double v -> {
        return a.longValue() - b.doubleValue();
      }
      case BigDecimal decimal -> {
        return new BigDecimal(a.longValue()).subtract(decimal);
      }
      default -> {
      }
      }
    }
    case Short i -> {
      switch (b) {
      case Integer integer -> {
        try {
          return Math.subtractExact(a.shortValue(), b.intValue());
        } catch (final ArithmeticException e) {
          // SPECIAL CASE: UPGRADE TO LONG
          return (long) a.shortValue() - (long) b.intValue();
        }
      }
      case Long l -> {
        return a.shortValue() - b.longValue();
      }
      case Short aShort -> {
        // A SHORT - SHORT DIFFERENCE CAN NEVER OVERFLOW int (MAGNITUDE <= 2 * 32768), SO int ARITHMETIC IS ALWAYS EXACT HERE
        return a.shortValue() - b.shortValue();
      }
      case Float v -> {
        return a.shortValue() - b.floatValue();
      }
      case Double v -> {
        return a.shortValue() - b.doubleValue();
      }
      case BigDecimal decimal -> {
        return new BigDecimal(a.shortValue()).subtract(decimal);
      }
      default -> {
      }
      }
    }
    case Float v -> {
      if (b instanceof Integer)
        return a.floatValue() - b.intValue();
      else if (b instanceof Long)
        return a.floatValue() - b.longValue();
      else if (b instanceof Short)
        return a.floatValue() - b.shortValue();
      else if (b instanceof Float)
        return a.floatValue() - b.floatValue();
      else if (b instanceof Double)
        return widenFloat(a.floatValue()) - b.doubleValue();
      else if (b instanceof BigDecimal decimal)
        return floatToBigDecimal(a.floatValue()).subtract(decimal);
    }
    case Double v -> {
      switch (b) {
      case Integer i -> {
        return a.doubleValue() - b.intValue();
      }
      case Long l -> {
        return a.doubleValue() - b.longValue();
      }
      case Short i -> {
        return a.doubleValue() - b.shortValue();
      }
      case Float aFloat -> {
        return a.doubleValue() - widenFloat(b.floatValue());
      }
      case Double aDouble -> {
        return a.doubleValue() - b.doubleValue();
      }
      case BigDecimal decimal -> {
        return BigDecimal.valueOf(a.doubleValue()).subtract(decimal);
      }
      default -> {
      }
      }
    }
    case BigDecimal bigDecimal -> {
      switch (b) {
      case Integer i -> {
        return ((BigDecimal) a).subtract(new BigDecimal(b.intValue()));
      }
      case Long l -> {
        return ((BigDecimal) a).subtract(new BigDecimal(b.longValue()));
      }
      case Short i -> {
        return ((BigDecimal) a).subtract(new BigDecimal(b.shortValue()));
      }
      case Float v -> {
        return ((BigDecimal) a).subtract(floatToBigDecimal(b.floatValue()));
      }
      case Double v -> {
        return ((BigDecimal) a).subtract(BigDecimal.valueOf(b.doubleValue()));
      }
      case BigDecimal decimal -> {
        return ((BigDecimal) a).subtract(decimal);
      }
      default -> {
      }
      }
    }
    default -> {
    }
    }

    throw new IllegalArgumentException(
        "Cannot decrement value '" + a + "' (" + a.getClass() + ") with '" + b + "' (" + b.getClass() + ")");
  }

  /**
   * Widens a {@link Float} to a {@code double} through its decimal form rather than through
   * {@link Float#doubleValue()}. The primitive widening is exact on the BITS, which means it faithfully
   * reproduces the single precision rounding error as a double ({@code (double) 0.05f} is
   * 0.05000000074505806), so a float that reads as 0.05 would not compare equal to the double 0.05. Re-reading
   * the shortest decimal that round-trips the float removes the error instead of preserving it, which is what
   * {@link #convert} already does for the index path - the two have to agree or the same query answers
   * differently depending on whether an index happens to exist. The mapping is strictly monotonic, so the
   * resulting comparison is still a total order.
   * <p>
   * The decimal round-trip costs a string per call, so it is kept off the hot paths that do not need it: it is
   * reached only when a {@code Float} actually meets a {@code Double} or a {@link BigDecimal}, never when both
   * operands already share a type, and never for an integral float at or below 2^24, which widens exactly.
   *
   * @param f the float to widen
   *
   * @return the double that reads the same in decimal
   */
  public static double widenFloat(final float f) {
    // NaN and the infinities have no shorter decimal form: widen them directly and skip the parse.
    if (Float.isNaN(f) || Float.isInfinite(f))
      return f;
    // An integral float at or below 2^24 is the only integer inside its own rounding interval (the ulp is at most 1
    // there), so its shortest decimal is that integer and the primitive widening is already exact. The bound is not
    // conservative and must not be raised: above it the ulp exceeds 1 and a shorter decimal fits in the same interval,
    // so the two diverge - 33554448f widens to 33554448 but reads as 3.355445E7, which is 33554450.
    if (f == (long) f && Math.abs(f) <= EXACT_INTEGRAL_FLOAT)
      return f;
    return Double.parseDouble(Float.toString(f));
  }

  /**
   * Builds the {@link BigDecimal} that reads the same in decimal as the given {@link Float}. {@code
   * BigDecimal.valueOf(float)} has no float overload, so the argument widens through {@code double} first and
   * the single precision rounding error is carried into the decimal. See {@link #widenFloat}.
   *
   * @param value the float to convert
   *
   * @return the decimal that reads the same
   *
   * @throws NumberFormatException if the float is NaN or infinite - {@link BigDecimal} cannot represent those at
   *                               all, so there is nothing to return. This is what {@code BigDecimal.valueOf(float)}
   *                               did before it, so callers that already reached it are unaffected, but unlike
   *                               {@link #widenFloat} this one has no non-finite path to fall back on
   */
  public static BigDecimal floatToBigDecimal(final float value) {
    return new BigDecimal(Float.toString(value));
  }

  /**
   * Answers whether the given {@code long} survives a round trip through {@code double}. Above 2^53 it does not:
   * the mantissa runs out and consecutive doubles are two or more apart, so a whole band of distinct longs share
   * one double and a comparison performed in {@code double} reports them equal (issue #7628). Callers that need an
   * exact answer for such a long promote both operands to {@link BigDecimal} instead of to {@code double}.
   *
   * @param value the long to test
   *
   * @return {@code true} when {@code (long) (double) value == value} for every long of this magnitude
   */
  public static boolean isExactAsDouble(final long value) {
    return value >= -EXACT_INTEGRAL_DOUBLE && value <= EXACT_INTEGRAL_DOUBLE;
  }

  /**
   * Converts a {@link BigInteger} to the closest {@code double}, clamped to a finite value. {@code
   * BigInteger.doubleValue()} returns {@link Double#POSITIVE_INFINITY}/{@link Double#NEGATIVE_INFINITY} once the
   * magnitude exceeds a double's range, and this method exists for exactly the caller that would otherwise compare
   * that infinity against a genuinely infinite {@code Float}/{@code Double} operand as equal - {@code
   * BigInteger.TEN.pow(400)} is finite and enormous, not infinite, and must keep comparing less than
   * {@link Double#POSITIVE_INFINITY} (issue #7669 review, CodeRabbit).
   *
   * @param value the operand to convert
   *
   * @return the closest finite {@code double}, or {@code +-Double.MAX_VALUE} for a magnitude {@code double} cannot
   * represent at all
   */
  public static double finiteDoubleValue(final BigInteger value) {
    final double converted = value.doubleValue();
    return Double.isFinite(converted) ? converted : value.signum() < 0 ? -Double.MAX_VALUE : Double.MAX_VALUE;
  }

  /**
   * The {@code double} a decimal is compared with once the other operand is an infinity or NaN, which has no decimal form: the
   * decimal itself, or the largest double of its sign when it lies past the double range, so it still orders below an infinity.
   */
  public static double finiteDoubleValue(final BigDecimal value) {
    final double converted = value.doubleValue();
    return Double.isFinite(converted) ? converted : value.signum() < 0 ? -Double.MAX_VALUE : Double.MAX_VALUE;
  }

  /**
   * Answers whether the given {@code double} is an integer past 2^53 in the {@code long} range, {@code -2^63} included: every double of
   * that magnitude is an integer, which its shortest decimal is not always ({@code 2^60} prints as {@code 1.152921504606847E18}). Such
   * a double is compared, and keyed, as the {@code long} it holds (issue #16338).
   */
  public static boolean isLargeIntegralDouble(final double d) {
    // a NaN fails every comparison
    return d > EXACT_INTEGRAL_DOUBLE && d < LONG_RANGE_END || d < -EXACT_INTEGRAL_DOUBLE && d >= -LONG_RANGE_END;
  }

  /**
   * The {@link BigDecimal} a floating point operand is compared as with a number a {@code double} cannot hold. It is the shortest
   * decimal that round-trips the value rather than its binary expansion, the one {@link #widenFloat} reads, so that {@code 0.1} is one
   * tenth; except past 2^53 in the {@code long} range, where it is the integer the {@code double} holds
   * ({@link #isLargeIntegralDouble}): with the shortest decimal the double 2^60 was not equal to the LONG 2^60, and was equal to
   * another one (issue #16338). A {@code Float} is widened through its decimal form first.
   * <p>
   * Either reading lies in the rounding interval of the value, so the readings order the values as the values order themselves, and
   * comparing numbers of every class by them is one total order.
   *
   * @param value the operand, which must be finite
   *
   * @return the decimal it is compared as
   */
  public static BigDecimal floatingToBigDecimal(final Number value) {
    if (value instanceof BigDecimal bigDecimal)
      return bigDecimal;
    final double d = value instanceof Float float1 ? widenFloat(float1) : value.doubleValue();
    if (isLargeIntegralDouble(d))
      return BigDecimal.valueOf((long) d);
    return value instanceof Float float1 ? floatToBigDecimal(float1) : BigDecimal.valueOf(d);
  }

  /**
   * Answers whether {@code key}, a number as {@link #normalizeNumberForKey} keys one, is the shortest decimal of a {@code double} that
   * holds another integer. A version before issue #16338 keyed the double so, and keys it now as the integer it holds: what persists such
   * keys cannot tell whether this one stands for that double or for the number it spells.
   */
  public static boolean mayBeDecimalKeyOfLargeDouble(final Object key) {
    if (key instanceof Long l) {
      final double d = l;
      return isLargeIntegralDouble(d) && (long) d != l && BigDecimal.valueOf(d).compareTo(BigDecimal.valueOf(l)) == 0;
    }
    if (key instanceof BigDecimal decimal) {
      final double d = decimal.doubleValue();
      return isLargeIntegralDouble(d) && BigDecimal.valueOf(d).compareTo(decimal) == 0;
    }
    return false;
  }

  /**
   * Answers whether the given floating point operand has an exact {@link BigDecimal} form. NaN and the infinities
   * do not, so a comparison involving one of them stays in {@code double}, where {@code Double.compare} already
   * orders them totally.
   * <p>
   * FOR AN OPERAND WHOSE STATIC TYPE IS {@link Number} - which is what {@code BinaryComparator} holds, having read
   * the value out of a record. A caller holding a primitive {@code float}/{@code double}, as two of the
   * {@link #castComparableNumber} branches below do, calls {@code Float.isFinite}/{@code Double.isFinite} directly
   * instead: routing those through here would box the operand on a comparison path that is otherwise
   * allocation-free. The apparent inconsistency is that trade, not an oversight (raised in review).
   *
   * @param value the operand
   *
   * @return {@code true} when the value is finite
   */
  public static boolean isFinite(final Number value) {
    if (value instanceof Float float1)
      return !float1.isNaN() && !float1.isInfinite();
    if (value instanceof Double double1)
      return !double1.isNaN() && !double1.isInfinite();
    return true;
  }

  /**
   * Equality between two numbers of possibly different types. Besides what {@link #castComparableNumber} answers it
   * accepts a narrower floating type as equal when the other operand converts to it exactly: a FLOAT holding 0.1f
   * equals the double 0.10000000149011612 ({@code (double) f}, what a client reading the FLOAT back hands in) and a
   * DOUBLE holding 0.1 equals the BigDecimal 0.10000000000000001. That is the rule an index applies to its key
   * ({@code Type.convert} to the key type), so a lookup answers the same with and without the index (issue #8882).
   * Ordering is untouched: it keeps the decimal reading of {@link #widenFloat}.
   * <p>
   * The relation is not transitive (0.1f equals both 0.1 and 0.10000000149011612, which differ) and the Double/BigDecimal
   * rule is as loose as the double's ulp, as the index's is, for a decimal of at most 17 significant digits; a longer one
   * is compared exactly (issue #8872, see {@link #doubleEqualsDecimal}): never use it for hashing or grouping. NaN equals NaN here, as
   * {@code Double.equals} says; a caller needing the IEEE answer (Cypher) guards for it.
   *
   * @param left  the first operand
   * @param right the second operand
   *
   * @return {@code true} when the two numbers are equal
   */
  public static boolean numbersEqual(final Number left, final Number right) {
    // a BigDecimal is always finite, and the promotion below cannot read NaN or an infinity as one
    if ((right instanceof BigDecimal && !isFinite(left)) || (left instanceof BigDecimal && !isFinite(right)))
      return false;

    // Float against Double is the common scan pair: answered without the array castComparableNumber allocates
    if (left instanceof Float f && right instanceof Double d)
      return floatEqualsDouble(f, d);
    if (left instanceof Double d && right instanceof Float f)
      return floatEqualsDouble(f, d);

    final Number[] pair = castComparableNumber(left, right);
    if (pair[0].equals(pair[1]))
      return true;
    // Double.equals separates the two zeros; IEEE 754 and openCypher do not (issue #8920)
    if (pair[0] instanceof Double a && pair[1] instanceof Double b && a == 0.0d && b == 0.0d)
      return true;
    // the same for a FLOAT met by a BYTE, a SHORT or another FLOAT: Float.equals separates the two zeros as well
    if (pair[0] instanceof Float a && pair[1] instanceof Float b && a == 0.0f && b == 0.0f)
      return true;

    if (left instanceof Float f)
      return narrowsTo(f, right);
    if (right instanceof Float f)
      return narrowsTo(f, left);
    if (left instanceof Double d && right instanceof BigDecimal bd)
      return doubleEqualsDecimal(d, bd);
    if (left instanceof BigDecimal bd && right instanceof Double d)
      return doubleEqualsDecimal(d, bd);
    return false;
  }

  /**
   * A DOUBLE against a BigDecimal. A decimal of at most {@link #MAX_DOUBLE_DIGITS} significant digits is what a double
   * carries (the {@code printf("%.17g")} round-trip form), so it equals the double it narrows to, as an index key
   * converted to DOUBLE does (issue #8882). A longer decimal says more than any double can: it is compared exactly, as
   * the ordering operators compare it, so a value is never equal to such a bound and below it at once, and a DOUBLE
   * column against an 18+ digit SQL literal answers the exact comparison (issue #8872). The exact binary expansion of
   * the stored double ({@code new BigDecimal(d)}) still equals it.
   */
  private static boolean doubleEqualsDecimal(final double d, final BigDecimal bd) {
    if (!Double.isFinite(d))
      return false;
    if (bd.precision() <= MAX_DOUBLE_DIGITS)
      return BinaryComparator.compareDoubles(d, bd.doubleValue()) == 0;
    // the decimal a large double prints as equals it too, however many of its digits are zeros: 1152921504606847000 has 19, and is 2^60.
    // Any other double is ordered as that decimal, which needs no loosening
    return new BigDecimal(d).compareTo(bd) == 0 || isLargeIntegralDouble(d) && BigDecimal.valueOf(d).compareTo(bd) == 0;
  }

  // Deliberately as loose as the index key: Type.convert narrows the operand, so 1e-50 reads as 0.0f and finds it (#8882)
  private static boolean floatEqualsDouble(final float f, final double d) {
    // same answer as the castComparableNumber path: the decimal reading of f, else the double that narrows to f
    return BinaryComparator.compareDoubles(widenFloat(f), d) == 0 || narrowsTo(f, d);
  }

  /**
   * True when one operand is a {@code Float} and the other a {@code Double} or {@code BigDecimal} that narrows to it: the pair
   * {@link #numbersEqual} calls equal and the index, which converts a bound to its FLOAT key, finds together (issue #8882).
   * The ordering operators ask it first, through {@link #equalsLooserThanOrder}, so a value is never equal to a bound and less than it
   * at once (issue #8919). Allocates nothing. Equality through narrowing is not transitive (0.1f equals the double 0.1 but is below
   * 0.10000000149011612), so this is for comparing a value with a bound, never for sorting.
   */
  public static boolean floatNarrowsToOperand(final Number left, final Number right) {
    if (left instanceof Float f)
      return narrowsTo(f, right);
    if (right instanceof Float f)
      return narrowsTo(f, left);
    return false;
  }

  /**
   * True when {@link #numbersEqual} calls the two numbers equal although comparing their exact values orders them apart: the pair
   * {@link #floatNarrowsToOperand} answers, and a DOUBLE against a DECIMAL it equals, which is as loose as the double's ulp for a
   * decimal of at most {@link #MAX_DOUBLE_DIGITS} digits (see {@link #doubleEqualsDecimal}, issue #14700). The ordering operators and
   * BETWEEN ask it first, so a value is never equal to a bound and above or below it at once. The same pairs are the ones a DECIMAL
   * index key has to be found by, see {@code FloatingKeyBound}. The relation is not transitive, so this is for comparing a value with
   * a bound, never for sorting. Allocates nothing.
   */
  public static boolean equalsLooserThanOrder(final Number left, final Number right) {
    if (floatNarrowsToOperand(left, right))
      return true;
    if (left instanceof Double d && right instanceof BigDecimal bd)
      return doubleEqualsDecimal(d, bd);
    if (left instanceof BigDecimal bd && right instanceof Double d)
      return doubleEqualsDecimal(d, bd);
    return false;
  }

  private static boolean narrowsTo(final float f, final Number other) {
    if (other instanceof Double || other instanceof BigDecimal)
      // + 0.0f maps negative zero onto zero, which is one value (issue #8920); Float.compare is for the NaN-free total order
      return Float.isFinite(f) && Float.compare(f + 0.0f, other.floatValue() + 0.0f) == 0;
    return false;
  }

  /**
   * Whether {@link #castComparableNumber(Number, Number)} would leave both of its operands exactly as they are: two
   * numbers of one class, and not a pair of {@link BigDecimal}s (a pair of decimals is stripped of its trailing zeros,
   * so the cast is not the identity for it).
   * <p>
   * The cast answers a fresh pair of numbers on every call, so a caller that folds a value into a running one asks
   * this first: the fold of a column of one numeric type - what a typed column holds - is the case where the pair
   * says nothing, and an aggregation over a million rows allocated a million pairs to say it.
   *
   * @param left  the first operand
   * @param right the second operand
   *
   * @return {@code true} when the cast would change neither operand
   */
  public static boolean castComparableNumberIsIdentity(final Number left, final Number right) {
    return left.getClass() == right.getClass() && !(left instanceof BigDecimal);
  }

  /**
   * Moves two numbers to their common class for an equality or an ordering. A pair that lands on {@link BigDecimal} is
   * stripped of its trailing zeros, so that {@link BigDecimal#equals} (scale-sensitive) agrees with
   * {@link BigDecimal#compareTo} (#7613). A caller that answers one of the two operands as a value, rather than only
   * comparing them, uses {@link #castOrderableNumber(Number, Number)} instead.
   */
  public static Number[] castComparableNumber(final Number left, final Number right) {
    final Number[] pair = castOrderableNumber(left, right);
    if (pair[0] instanceof BigDecimal bigDecimal && pair[1] instanceof BigDecimal bigDecimal1) {
      // BigDecimal.equals() is scale-sensitive (BigDecimal("5").equals(BigDecimal("5.0")) is false, even though
      // compareTo() answers 0), so a couple that lands here with different scales makes every equals()-based
      // caller (QueryOperatorEquals, BinaryComparator.equals()) disagree with the compareTo()-based operators
      // on the identical pair of values (issue #7613). Stripping both to their canonical scale, the same
      // treatment normalizeNumberForKey already applies for GROUP BY/DISTINCT keys, makes equals() agree with
      // compareTo() by construction for every caller at once.
      pair[0] = bigDecimal.stripTrailingZeros();
      pair[1] = bigDecimal1.stripTrailingZeros();
    }
    return pair;
  }

  /**
   * Moves two numbers to their common class, as {@link #castComparableNumber(Number, Number)} does, without stripping a
   * pair of decimals of their trailing zeros: for a caller that orders the two numbers and answers one of them as a value
   * (min(), max(), the STATS facet). An operand that stays in its own class comes back as it was given, and one widened to
   * {@link BigDecimal} keeps the natural scale of its conversion ({@code 200} stays {@code 200}). The strip made the answer
   * a DECIMAL with a scale no row holds, {@code 200} coming back as {@code 2E+2} (#14932). {@link BigDecimal#compareTo}
   * ignores the scale, so the order of the pair is the same.
   *
   * @param left  the first operand
   * @param right the second operand
   *
   * @return the pair in a common class
   */
  public static Number[] castOrderableNumber(Number left, Number right) {
    // CHECK FOR CONVERSION
    if (left instanceof Short) {
      // SHORT
      if (right instanceof Integer)
        left = left.intValue();
      else if (right instanceof Long)
        left = left.longValue();
      else if (right instanceof Float)
        left = left.floatValue();
      else if (right instanceof Double)
        left = left.doubleValue();
      else if (right instanceof BigDecimal)
        left = new BigDecimal(left.intValue());
      else if (right instanceof Byte)
        // the byte widens: narrowing the short to a byte wraps every value outside -128..127 (issue #12681)
        right = right.shortValue();
      else if (right instanceof BigInteger bigInteger1) {
        // Mirrors the BigDecimal arm above: a BigInteger on the right has no narrower common type, so both
        // operands promote to BigDecimal (issue #7669).
        left = new BigDecimal(left.intValue());
        right = new BigDecimal(bigInteger1);
      }

    } else if (left instanceof Integer) {
      // INTEGER
      if (right instanceof Long)
        left = left.longValue();
      else if (right instanceof Float float1) {
        // Narrowing an int to float loses precision above 2^24 (issue #7614), e.g. Integer.MAX_VALUE would
        // become 2.1474836E9. Both operands meet at double instead, which holds every int exactly.
        left = left.doubleValue();
        right = widenFloat(float1);
      } else if (right instanceof Double)
        left = left.doubleValue();
      else if (right instanceof BigDecimal)
        left = new BigDecimal(left.intValue());
      else if (right instanceof Short)
        right = right.intValue();
      else if (right instanceof Byte)
        right = right.intValue();
      else if (right instanceof BigInteger bigInteger1) {
        left = new BigDecimal(left.intValue());
        right = new BigDecimal(bigInteger1);
      }

    } else if (left instanceof Long) {
      // LONG
      if (right instanceof Float float1) {
        // Narrowing a long to float loses precision above 2^24 (issue #7614), e.g. 16777217L would collapse
        // onto the same float as 16777216L. Both operands meet at double instead, which holds every long
        // exactly up to 2^53 - the same promotion BinaryComparator.compareWideningLong already applies. Past
        // that bound double runs out of mantissa too and the same collapse returns one band higher, so a long
        // that big meets the float in BigDecimal instead (issue #7628).
        if (isExactAsDouble(left.longValue()) || !Float.isFinite(float1)) {
          left = left.doubleValue();
          right = widenFloat(float1);
        } else {
          left = BigDecimal.valueOf(left.longValue());
          right = floatingToBigDecimal(float1);
        }
      } else if (right instanceof Double double1) {
        // Same 2^53 bound as the Float branch above (issue #7628)
        if (isExactAsDouble(left.longValue()) || !Double.isFinite(double1))
          left = left.doubleValue();
        else {
          left = BigDecimal.valueOf(left.longValue());
          right = floatingToBigDecimal(double1);
        }
      } else if (right instanceof BigDecimal)
        left = new BigDecimal(left.longValue());
      else if (right instanceof Integer || right instanceof Byte || right instanceof Short)
        right = right.longValue();
      else if (right instanceof BigInteger bigInteger1) {
        left = new BigDecimal(left.longValue());
        right = new BigDecimal(bigInteger1);
      }

    } else if (left instanceof Float) {
      // FLOAT
      if (right instanceof Double)
        left = widenFloat(left.floatValue());
      else if (right instanceof BigDecimal bigDecimal) {
        if (isFinite(left))
          left = floatingToBigDecimal(left);
        else {
          left = left.doubleValue();
          right = finiteDoubleValue(bigDecimal);
        }
      } else if (right instanceof Byte || right instanceof Short)
        right = right.floatValue();
      else if (right instanceof Integer) {
        // Symmetric case of the INTEGER branch above: narrowing the integral operand to float would lose
        // precision above 2^24 (issue #7614), so both meet at double instead, which holds every int exactly.
        left = widenFloat(left.floatValue());
        right = right.doubleValue();
      } else if (right instanceof Long) {
        // Symmetric case of the LONG branch above: double for a long inside 2^53, BigDecimal past it (#7614/#7628)
        final float float1 = left.floatValue();
        if (isExactAsDouble(right.longValue()) || !Float.isFinite(float1)) {
          left = widenFloat(float1);
          right = right.doubleValue();
        } else {
          left = floatingToBigDecimal(float1);
          right = BigDecimal.valueOf(right.longValue());
        }
      } else if (right instanceof BigInteger bigInteger1) {
        // Same non-finite guard as the Long branch above: floatToBigDecimal() throws NumberFormatException on
        // NaN/Infinity, which BigDecimal cannot represent at all, so a non-finite float meets the BigInteger in
        // double instead - Double.compare() already orders NaN/Infinity totally (issue #7669 review, CodeRabbit).
        final float float1 = left.floatValue();
        if (Float.isFinite(float1)) {
          left = floatingToBigDecimal(float1);
          right = new BigDecimal(bigInteger1);
        } else {
          left = widenFloat(float1);
          right = finiteDoubleValue(bigInteger1);
        }
      }

    } else if (left instanceof Double) {
      // DOUBLE
      if (right instanceof BigDecimal bigDecimal) {
        if (isFinite(left))
          left = floatingToBigDecimal(left);
        else
          right = finiteDoubleValue(bigDecimal);
      } else if (right instanceof Float float1)
        right = widenFloat(float1);
      else if (right instanceof Long long1) {
        // Symmetric case of the LONG branch above (issue #7628)
        final double double1 = left.doubleValue();
        if (isExactAsDouble(long1) || !Double.isFinite(double1))
          right = right.doubleValue();
        else {
          left = floatingToBigDecimal(double1);
          right = BigDecimal.valueOf(long1);
        }
      } else if (right instanceof Byte || right instanceof Short || right instanceof Integer)
        right = right.doubleValue();
      else if (right instanceof BigInteger bigInteger1) {
        // Same guard as the Long branch above: BigDecimal.valueOf(double) throws NumberFormatException on
        // NaN/Infinity (issue #7669 review, CodeRabbit).
        final double double1 = left.doubleValue();
        if (Double.isFinite(double1)) {
          left = floatingToBigDecimal(double1);
          right = new BigDecimal(bigInteger1);
        } else
          right = finiteDoubleValue(bigInteger1);
      }

    } else if (left instanceof BigInteger bigInteger) {
      // Mirrors the BigDecimal branch below: a BigInteger operand has no narrower common type with any other
      // Number, so both sides promote to BigDecimal (issue #7669 - the missing left-hand counterpart of #7623).
      if (right instanceof Integer integer) {
        left = new BigDecimal(bigInteger);
        right = new BigDecimal(integer);
      } else if (right instanceof Long long1) {
        left = new BigDecimal(bigInteger);
        right = new BigDecimal(long1);
      } else if (right instanceof Float float1) {
        // Non-finite guard, symmetric with the Float branch's own BigInteger arm above (issue #7669 review,
        // CodeRabbit): floatToBigDecimal() throws NumberFormatException on NaN/Infinity.
        if (Float.isFinite(float1)) {
          left = new BigDecimal(bigInteger);
          right = floatingToBigDecimal(float1);
        } else {
          left = finiteDoubleValue(bigInteger);
          right = widenFloat(float1);
        }
      } else if (right instanceof Double double1) {
        // Non-finite guard, symmetric with the Double branch's own BigInteger arm above (issue #7669 review,
        // CodeRabbit): BigDecimal.valueOf(double) throws NumberFormatException on NaN/Infinity.
        if (Double.isFinite(double1)) {
          left = new BigDecimal(bigInteger);
          right = floatingToBigDecimal(double1);
        } else
          left = finiteDoubleValue(bigInteger);
      } else if (right instanceof Short short1) {
        left = new BigDecimal(bigInteger);
        right = new BigDecimal(short1);
      } else if (right instanceof Byte byte1) {
        left = new BigDecimal(bigInteger);
        right = new BigDecimal(byte1);
      } else if (right instanceof BigDecimal)
        left = new BigDecimal(bigInteger);

    } else if (left instanceof BigDecimal bigDecimal) {
      // DOUBLE
      if (right instanceof Integer integer)
        right = new BigDecimal(integer);
      else if (right instanceof Long long1)
        // The Long case was missing, so the couple came back as (BigDecimal, Long) and the caller's compareTo()
        // threw ClassCastException - `WHERE decimalProperty > 3000000000` crashed rather than answered (issue #7609).
        right = new BigDecimal(long1);
      else if (right instanceof Float float1) {
        if (isFinite(float1))
          right = floatingToBigDecimal(float1);
        else {
          // an infinity or NaN has no decimal form: both meet at double, the decimal clamped so it still orders below an infinity (issue #12694)
          left = finiteDoubleValue(bigDecimal);
          right = float1.doubleValue();
        }
      } else if (right instanceof Double double1) {
        if (Double.isFinite(double1))
          right = floatingToBigDecimal(double1);
        else
          left = finiteDoubleValue(bigDecimal);
      } else if (right instanceof Short short1)
        right = new BigDecimal(short1);
      else if (right instanceof Byte byte1)
        right = new BigDecimal(byte1);
      else if (right instanceof BigInteger bigInteger1)
        // Same hole the missing Long arm left before #7609: without this, the couple comes back as
        // (BigDecimal, BigInteger) and the caller's compareTo()/equals() throws ClassCastException.
        right = new BigDecimal(bigInteger1);
    } else if (left instanceof Byte) {
      if (right instanceof Short)
        left = left.shortValue();
      else if (right instanceof Integer)
        left = left.intValue();
      else if (right instanceof Long)
        left = left.longValue();
      else if (right instanceof Float)
        left = left.floatValue();
      else if (right instanceof Double)
        left = left.doubleValue();
      else if (right instanceof BigDecimal)
        left = new BigDecimal(left.intValue());
      else if (right instanceof BigInteger bigInteger1) {
        left = new BigDecimal(left.intValue());
        right = new BigDecimal(bigInteger1);
      }
    }

    return new Number[] { left, right };
  }

  /**
   * Returns a canonical representation of a value to be used as a hash/equality key (e.g. GROUP BY or DISTINCT keys).
   * <p>
   * Java boxed numbers do not equate across types or scales: {@code Integer(1).equals(Long(1))} is {@code false} and
   * {@code BigDecimal("1").equals(BigDecimal("1.0"))} is {@code false} (different scale). When the same logical value
   * reaches a grouping step represented with different numeric types (e.g. an Integer from an index scan and a
   * BigDecimal from arithmetic), this would split a single logical group into several. To avoid that, every finite
   * {@link Number} is normalised to one representation of its value, so numerically-equal values share the same
   * {@code equals}/{@code hashCode}: a {@link Long} for an integer within the {@code long} range, a {@link BigDecimal}
   * with trailing zeros stripped for any other value. Non-finite floating point values (NaN, +/-Infinity) cannot be
   * represented as BigDecimal and are returned unchanged; all non-numeric values are returned unchanged.
   * <p>
   * The value is the one the stripped BigDecimal of {@link #floatingToBigDecimal} holds, the one the comparison operators read: the
   * {@code Long} only stands in for the BigDecimal of an integer, so two numbers share a key exactly when their stripped
   * BigDecimals are equal. It spares the integral keys - the most common numeric GROUP BY key - a
   * BigDecimal and the divisions that strip it on every row (issue #9496).
   *
   * @param value the value to normalise (may be {@code null})
   *
   * @return the canonical key for the value
   */
  public static Object normalizeNumberForKey(final Object value) {
    if (value instanceof Number) {
      if (value instanceof Long)
        return value;
      if (value instanceof Integer || value instanceof Short || value instanceof Byte)
        return ((Number) value).longValue();
      if (value instanceof BigDecimal bigDecimal)
        return integralAsLong(bigDecimal.stripTrailingZeros());
      if (value instanceof BigInteger bigInteger)
        // Stripped like every other arm, so a BigInteger 100 keys the same as an Integer 100 or a Double 100.0
        // (issue #7623) rather than landing at scale 0 while the decimal paths land at scale -2.
        return integralAsLong(new BigDecimal(bigInteger).stripTrailingZeros());
      if (value instanceof Double || value instanceof Float) {
        // A Float reaches its key through the decimal form, as it does everywhere else a Float meets a wider type:
        // .doubleValue() would key 0.05f as 0.05000000074505806 while the Double 0.05 keys as 0.05, splitting one
        // logical group in two - which is the very thing this method exists to prevent (issue #7609).
        final double d = value instanceof Float float1 ? widenFloat(float1) : ((Number) value).doubleValue();
        if (Double.isNaN(d) || Double.isInfinite(d))
          return value;
        // AN INTEGRAL DOUBLE UP TO 2^53 IS AN INTEGER ITS DECIMAL FORM WRITES EXACTLY (THE SHORTEST DIGITS THAT TELL IT FROM
        // ITS NEIGHBOURS, WHICH ARE AT MOST 1 APART): BigDecimal.valueOf(d) WOULD HOLD THAT INTEGER, KEYED AS ITS Long
        // PAST IT, IN THE RANGE OF A long, IT IS THE INTEGER IT HOLDS, AS THE COMPARISON WITH A LONG READS IT (ISSUE #16338)
        if (d == Math.rint(d) && Math.abs(d) <= EXACT_INTEGRAL_DOUBLE || isLargeIntegralDouble(d))
          return (long) d;
        return integralAsLong(BigDecimal.valueOf(d).stripTrailingZeros());
      }
      // Integer/Long/Short/Byte/AtomicInteger/AtomicLong and other integral numbers: an Integer 100 and a Double 100.0
      // land on the same key instead of splitting one GROUP BY/DISTINCT group in two (issue #7623).
      return ((Number) value).longValue();
    }
    return value;
  }

  /** A stripped BigDecimal holding an integer within the {@code long} range as that {@link Long}, any other as it is. */
  private static Object integralAsLong(final BigDecimal stripped) {
    // STRIPPED, AN INTEGER HAS A SCALE OF 0 OR LESS, AND precision - scale DIGITS: UP TO 18 ALWAYS FIT A long, 19 MAY
    if (stripped.scale() > 0)
      return stripped;
    final int digits = stripped.precision() - stripped.scale();
    if (digits <= 18 || digits == 19 && stripped.compareTo(LONG_MIN_DECIMAL) >= 0 && stripped.compareTo(LONG_MAX_DECIMAL) <= 0)
      return stripped.longValue();
    return stripped;
  }

  /**
   * Deep variant of {@link #normalizeNumberForKey}: canonicalizes the numbers held inside a list, a set, a map or a Java
   * array too, so {@code [1]}, {@code [1L]} and {@code [1.0]}, or {@code {a: 1}} and {@code {a: 1L}}, key the same way the
   * scalars do (issue #8977). The keys of a map are kept as they are, they are rarely numbers. A list and an object array
   * key as lists, a set as a set (it compares without order), a map as a map. A primitive array (a vector, a byte buffer)
   * is wrapped by content without boxing its elements, and a list, set or map that holds no number, collection, map or
   * array is returned as it is, so the common case copies nothing, and the returned collection is then the caller's own instance, which
   * the key must not outlive a mutation of. A String returns at once; a list of numbers (an embedding) is copied and boxed, so
   * DISTINCT or GROUP BY over such a column allocates per row.
   *
   * @param value the value to normalise (may be {@code null})
   *
   * @return the canonical key for the value
   */
  public static Object normalizeForKey(final Object value) {
    if (value instanceof String)
      return value;
    if (value == null || value instanceof Number)
      return normalizeNumberForKey(value);
    if (value instanceof Set<?> set) {
      if (holdsOnlyPlainValues(set))
        return set;
      final Set<Object> items = new HashSet<>((int) (set.size() / 0.75f) + 1);
      for (final Object item : set)
        items.add(normalizeForKey(item));
      return items;
    }
    if (value instanceof Collection<?> collection) {
      if (collection instanceof List<?> && holdsOnlyPlainValues(collection))
        return collection;
      final List<Object> items = new ArrayList<>(collection.size());
      for (final Object item : collection)
        items.add(normalizeForKey(item));
      return items;
    }
    if (value instanceof Map<?, ?> map) {
      if (holdsOnlyPlainValues(map.values()))
        return map;
      final Map<Object, Object> entries = new HashMap<>((int) (map.size() / 0.75f) + 1);
      for (final Map.Entry<?, ?> entry : map.entrySet())
        entries.put(entry.getKey(), normalizeForKey(entry.getValue()));
      return entries;
    }
    // A lightweight edge, as a record or as the row that holds one, keys as the relationship it is: two parallel lightweight edges
    // of one type over the same ordered pair share their RID but are two relationships, as SELECT DISTINCT and openCypher tell them
    // apart (issues #10008, #12132, #14858). Any other record keeps itself as its key
    if (value instanceof Identifiable identifiable)
      return identifiable.getIdentity() instanceof LightEdgeRID light ? light.distinctKey() : value;
    if (value instanceof Result result && result.isElement() && result.getElement().get().getIdentity() instanceof LightEdgeRID light)
      return light.distinctKey();
    if (value.getClass().isArray()) {
      if (value instanceof Object[] objects) {
        final List<Object> items = new ArrayList<>(objects.length);
        for (final Object item : objects)
          items.add(normalizeForKey(item));
        return items;
      }
      return new PrimitiveArrayKey(value);
    }
    // A temporal keys as the value "=" reads it, whatever Java class holds it: a stored DATETIME, a java.util.Date and the
    // ZonedDateTime in UTC of one instant are one group, the rule openCypher's grouping applies (issues #10526, #10696)
    // ZonedDateTime, LocalDate, LocalTime and OffsetTime are their own key: only the classes that are not pay the lookup
    return needsTemporalKey(value) ? TemporalUtil.distinctKey(value) : value;
  }

  private static boolean holdsOnlyPlainValues(final Collection<?> values) {
    for (final Object item : values)
      // the commonest element, and none of the kinds below
      if (item instanceof String)
        continue;
      else if (item instanceof Number || item instanceof Collection || item instanceof Map || (item != null && item.getClass().isArray())
          || needsTemporalKey(item))
        return false;
    return true;
  }

  /** A temporal whose key is not the value itself, see {@link TemporalUtil#distinctKey(Object)}. */
  private static boolean needsTemporalKey(final Object value) {
    return value instanceof Date || value instanceof Calendar || value instanceof LocalDateTime || value instanceof OffsetDateTime
        || value instanceof Instant || value instanceof CypherTemporalValue || value instanceof Duration || value instanceof Period;
  }

  /**
   * A primitive array as a hash key: two arrays of the same type with the same content are equal, which the array itself does
   * not do (it compares by identity).
   * Floating point content compares by bits (as {@link Arrays#equals(float[], float[])}): NaN equals NaN, which is what grouping
   * wants, while 0.0 and -0.0 are different keys, unlike the numeric canonicalization of a scalar.
   */
  private record PrimitiveArrayKey(Object array) {
    @Override
    public boolean equals(final Object other) {
      if (this == other)
        return true;
      if (!(other instanceof PrimitiveArrayKey that) || !array.getClass().equals(that.array.getClass()))
        return false;
      return switch (array) {
        case byte[] a -> Arrays.equals(a, (byte[]) that.array);
        case short[] a -> Arrays.equals(a, (short[]) that.array);
        case int[] a -> Arrays.equals(a, (int[]) that.array);
        case long[] a -> Arrays.equals(a, (long[]) that.array);
        case float[] a -> Arrays.equals(a, (float[]) that.array);
        case double[] a -> Arrays.equals(a, (double[]) that.array);
        case char[] a -> Arrays.equals(a, (char[]) that.array);
        case boolean[] a -> Arrays.equals(a, (boolean[]) that.array);
        default -> false;
      };
    }

    @Override
    public int hashCode() {
      return switch (array) {
        case byte[] a -> Arrays.hashCode(a);
        case short[] a -> Arrays.hashCode(a);
        case int[] a -> Arrays.hashCode(a);
        case long[] a -> Arrays.hashCode(a);
        case float[] a -> Arrays.hashCode(a);
        case double[] a -> Arrays.hashCode(a);
        case char[] a -> Arrays.hashCode(a);
        case boolean[] a -> Arrays.hashCode(a);
        default -> 0;
      };
    }
  }

  /**
   * Convert the input object to an integer.
   *
   * @param value Any type supported
   *
   * @return The integer value if the conversion succeed, otherwise the IllegalArgumentException exception
   */
  public int asInt(final Object value) {
    if (value instanceof Number number)
      return number.intValue();
    else if (value instanceof String string)
      return Integer.parseInt(string);
    else if (value instanceof Boolean boolean1)
      return boolean1 ? 1 : 0;

    throw new IllegalArgumentException("Cannot convert value " + value + " to int for type: " + name);
  }

  /**
   * Convert the input object to a long.
   *
   * @param value Any type supported
   *
   * @return The long value if the conversion succeed, otherwise the IllegalArgumentException exception
   */
  public long asLong(final Object value) {
    if (value instanceof Number number)
      return number.longValue();
    else if (value instanceof String string)
      return Long.parseLong(string);
    else if (value instanceof Boolean boolean1)
      return boolean1 ? 1 : 0;

    throw new IllegalArgumentException("Cannot convert value " + value + " to long for type: " + name);
  }

  /**
   * Convert the input object to a Float.
   *
   * @param value Any type supported
   *
   * @return The float value if the conversion succeed, otherwise the IllegalArgumentException exception
   */
  public float asFloat(final Object value) {
    if (value instanceof Number number)
      return number.floatValue();
    else if (value instanceof String string)
      return Float.parseFloat(string);

    throw new IllegalArgumentException("Cannot convert value " + value + " to float for type: " + name);
  }

  /**
   * Convert the input object to a Double.
   *
   * @param value Any type supported
   *
   * @return The double value if the conversion succeed, otherwise the IllegalArgumentException exception
   */
  public double asDouble(final Object value) {
    if (value instanceof Number number)
      return number.doubleValue();
    else if (value instanceof String string)
      return Double.parseDouble(string);

    throw new IllegalArgumentException("Cannot convert value " + value + " to double for type: " + name);
  }

  public byte getBinaryType() {
    return binaryType;
  }

  /**
   * Convert the input object to a string.
   *
   * @param value Any type supported
   *
   * @return The string if the conversion succeed, otherwise the IllegalArgumentException exception
   */
  @Deprecated
  public String asString(final Object value) {
    return value.toString();
  }

  public boolean isMultiValue() {
    return this == LIST || this == MAP;
  }

  public boolean isLink() {
    return this == LINK;
  }

  public boolean isEmbedded() {
    return this == LIST || this == MAP;
  }

  /**
   * Whether a String stored under a property of this type is converted to it when read: the value as it was written before
   * the property was declared, or before the type existed (issue #8572).
   */
  public boolean isConvertedFromStoredString() {
    return this == OFFSET_TIME || this == LOCAL_TIME || this == ZONED_DATETIME || this == DURATION;
  }

  public Class<?> getDefaultJavaType() {
    return javaDefaultType;
  }

  /**
   * Returns the Java class a value of this type is materialised as once the schema has coerced it, i.e. the target
   * {@link #convert(Database, Object, Class, Property)} uses when a property declares this type.
   * <p>
   * This is {@link #getDefaultJavaType()} for every type except {@code DATE} and the {@code DATETIME} family, whose
   * runtime representation is configurable per database. Callers that need to reproduce the stored form of a value - the
   * write path in {@code MutableDocument}, and the partitioned bucket strategy that has to hash a lookup key the way
   * placement hashed the stored one (issue #5595) - must agree on this mapping, so it lives in one place.
   * <p>
   * The precision subtypes ({@code DATETIME_SECOND}, {@code DATETIME_MICROS}, {@code DATETIME_NANOS}) answer the class
   * the deserializer reads them back as: the configured datetime implementation, except that a sub-millisecond column
   * stays a {@code LocalDateTime} under an implementation that stops at the millisecond (issue #8158). Answering their
   * static default ({@code LocalDateTime}) instead used to be inert only while {@code convert} handed an
   * {@code Instant} or a zoned value back untouched; since it reads them into a {@code LocalDateTime} (issue #8886) the
   * write path would keep in memory a class the record never reads back as, and a partitioned type placed the record by
   * hashing one class and looked it up by hashing the other.
   *
   * @param database database whose {@code DATE}/{@code DATETIME} settings apply, or {@code null} to fall back to the
   *                 default Java type
   */
  public Class<?> getJavaImplementation(final Database database) {
    if (database instanceof DatabaseInternal internal) {
      if (this == DATE)
        return internal.getSerializer().getDateImplementation();
      if (this == DATETIME || this == DATETIME_SECOND)
        return internal.getSerializer().getDateTimeImplementation();
      if (this == DATETIME_MICROS || this == DATETIME_NANOS)
        return internal.getSerializer().getSubMillisDateTimeImplementation();
    }
    return javaDefaultType;
  }

  public Set<Type> getCastable() {
    return castable;
  }

  @Deprecated
  public Class<?>[] getJavaTypes() {
    return null;
  }

  public Object newInstance(final Object value) {
    return convert(null, value, javaDefaultType);
  }

  private static Date convertToDate(final Database database, final Object value, final Property property) {
    if (value instanceof Date date)
      return date;
    if (value instanceof Number number) {
      // a DATE column takes a count of days, whatever class holds it (issue #10910)
      if (isDateProperty(property))
        return new Date(dateNumberToEpochMillis(DateUtils.numberToEpochUnits(number)));
      return new Date(number.longValue());
    }
    else if (value instanceof Calendar calendar)
      return calendar.getTime();
    else if (value instanceof LocalDateTime time)
      return new Date(TimeUnit.MILLISECONDS.convert(time.toEpochSecond(ZoneOffset.UTC), TimeUnit.SECONDS) +//
          time.getLong(ChronoField.MILLI_OF_SECOND));
    else if (value instanceof Instant instant)
      return new Date(instant.toEpochMilli());
    else if (value instanceof ZonedDateTime time)
      return new Date(TimeUnit.MILLISECONDS.convert(time.toEpochSecond(), TimeUnit.SECONDS) +//
          time.getLong(ChronoField.MILLI_OF_SECOND));
    else if (value instanceof OffsetDateTime offset)
      return new Date(offset.toInstant().toEpochMilli());
    else if (value instanceof LocalDate date)
      return new Date(date.toEpochDay() * DateUtils.MS_IN_A_DAY);
    else if (value instanceof String valueAsString) {
      if (isDateProperty(property)) {
        if (FileUtils.isLong(valueAsString))
          return new Date(dateNumberToEpochMillis(Long.parseLong(valueAsString)));
        return dayWrittenAsDate(database, valueAsString);
      }
      if (database != null)
        return parseDate(database, valueAsString, database.getSchema().getDateTimeFormat(), database.getSchema().getDateFormat());
      if (FileUtils.isLong(valueAsString))
        return new Date(Long.parseLong(valueAsString));
      return dateFromSharedChain(null, valueAsString, null);
    }
    throw new IllegalArgumentException("Object of class " + value.getClass() + " cannot be converted to Date");
  }

  /**
   * Issue #16381.
   * <p>
   * The text written into a DATE property held as a {@code java.util.Date} or a {@code Calendar}: the UTC midnight of the day the
   * text names, which is the day the record stores and the value it reads back as. The text is read by the chain that reads it
   * for a DATETIME ({@link #parseDate}), so a pattern of the schema, a two-digit year, a date the lenient resolution moves and
   * a text that names its own offset or zone all read as they did. The one difference is where a text with no offset is anchored:
   * to UTC, the clock the stored day is counted on. Anchored to the default time zone of the JVM, as a DATETIME is, it was the day
   * before east of UTC, and with a late time of day the day after west of it.
   *
   * @throws DateTimeException        when the text is no date
   * @throws IllegalArgumentException when the text names a day a {@code Date} cannot hold
   */
  private static Date dayWrittenAsDate(final Database database, final String text) {
    // a text that is no date raises a DateTimeException, which convert() reports as it does for the other date targets
    final Date instant = database != null ?
        parseDate(database, text, database.getSchema().getDateTimeFormat(), database.getSchema().getDateFormat(), ZoneOffset.UTC) :
        dateFromSharedChain(null, text, ZoneOffset.UTC);
    final long day = Math.floorDiv(instant.getTime(), DateUtils.MS_IN_A_DAY);
    if (day < -DateUtils.MAX_DATE_DAY_COUNT)
      // the midnight of its day is before the first instant a Date can hold
      throw new IllegalArgumentException("Date value '" + text + "' is outside the supported range");
    return new Date(day * DateUtils.MS_IN_A_DAY);
  }

  /**
   * Reads {@code value} as a {@link Date} exactly the way {@link #convert} reads a String into one, with the two schema
   * patterns given instead of the ones in force: how a change of {@code arcadedb.dateFormat} or
   * {@code arcadedb.dateTimeFormat} asks whether the MIN and MAX of a date property, read through those patterns on every
   * write, stay readable under the new one before it is put in force (issue #9976 follow-up).
   *
   * @throws IllegalArgumentException when the text cannot be read as a date
   */
  public static Date parseDate(final Database database, final String value, final String dateTimeFormat,
      final String dateFormat) {
    return parseDate(database, value, dateTimeFormat, dateFormat, null);
  }

  /**
   * {@link #parseDate(Database, String, String, String)} with the zone a text that names none is anchored to.
   *
   * @param zoneOfZoneLessText the zone, or null for the one a DATETIME is read in: the default of the JVM for a pattern of the
   *                           schema, the zone of the database for the built-in shapes
   */
  private static Date parseDate(final Database database, final String value, final String dateTimeFormat, final String dateFormat,
      final ZoneId zoneOfZoneLessText) {
    if (FileUtils.isLong(value))
      return new Date(Long.parseLong(value));
    final TimeZone zone = zoneOfZoneLessText != null ? TimeZone.getTimeZone(zoneOfZoneLessText) : null;
    final Date fromDateTimeFormat = parseWithDateTimeFormat(dateTimeFormat, value, zone);
    if (fromDateTimeFormat != null)
      return fromDateTimeFormat;
    final Date fromDateFormat = parseFully(dateFormat, value, zone);
    if (fromDateFormat != null)
      return fromDateFormat;
    return dateFromSharedChain(database, value, zoneOfZoneLessText);
  }

  /**
   * The schema's date-time pattern, read so that it also takes the fractional second the JSON serializer renders into it (issue
   * #15444): {@code .123} after the seconds of a pattern that has no fraction field, 6 or 9 digits in a {@code SSS} field. Neither
   * is something {@code SimpleDateFormat} can read: it has no optional field, and its {@code S} is a COUNT of milliseconds, so it
   * reads {@code 10:30:00.123456} as 10:32:03.456 and {@code 10:30:00.5} as 5 ms past the second. The fraction is read by the
   * pattern's fraction-tolerant {@code java.time} formatter ({@link DateUtils#getFractionTolerantFormatter}), as a decimal
   * fraction:
   * <ul>
   *   <li>a pattern with an {@code S} field is read by it first, because {@code SimpleDateFormat} does not refuse the digits it
   *   misreads. A text it refuses (the strict resolver refuses a 30th of February the lenient {@code SimpleDateFormat} moves on)
   *   still goes to {@code SimpleDateFormat};</li>
   *   <li>any other pattern is read by {@code SimpleDateFormat} first, as always, and by the fraction-tolerant formatter only
   *   when it refuses the text, so a text it reads costs nothing more.</li>
   * </ul>
   */
  private static Date parseWithDateTimeFormat(final String pattern, final String value, final TimeZone zoneOfZoneLessText) {
    final boolean spellsFraction = DateUtils.scanSecondFields(pattern).hasFractionField();
    if (spellsFraction) {
      final Date withFraction = parseFractionTolerant(pattern, value, zoneOfZoneLessText);
      if (withFraction != null)
        return withFraction;
    }
    final Date exact = parseFully(pattern, value, zoneOfZoneLessText);
    return exact != null || spellsFraction ? exact : parseFractionTolerant(pattern, value, zoneOfZoneLessText);
  }

  private static Date parseFractionTolerant(final String pattern, final String value, final TimeZone zoneOfZoneLessText) {
    final Temporal parsed = DateUtils.parseWithFractionTolerantPattern(value, pattern);
    return parsed != null ? toDateAsSimpleDateFormatReadsIt(parsed, zoneOfZoneLessText) : null;
  }

  /**
   * The instant {@code SimpleDateFormat} would give the fields of {@code parsed}: the same calendar ({@link GregorianCalendar},
   * Julian before its 1582 cutover, where {@code java.time} is proleptic Gregorian), anchored to the same zone (the offset the
   * text named, otherwise the JVM's default, which a {@code SimpleDateFormat} built without one uses), so a text with a fraction
   * reads as the instant its whole second reads as, plus the fraction. The sub-millisecond digits are dropped, as a {@link Date}
   * cannot hold them.
   *
   * @param zoneOfZoneLessText the zone a text that names no offset is anchored to, or null for the JVM's default
   */
  private static Date toDateAsSimpleDateFormatReadsIt(final Temporal parsed, final TimeZone zoneOfZoneLessText) {
    final LocalDateTime local;
    final TimeZone zone;
    if (parsed instanceof OffsetDateTime offset) {
      local = offset.toLocalDateTime();
      zone = TimeZone.getTimeZone(offset.getOffset());
    } else {
      local = (LocalDateTime) parsed;
      zone = zoneOfZoneLessText != null ? zoneOfZoneLessText : TimeZone.getDefault();
    }
    final GregorianCalendar calendar = new GregorianCalendar(zone, Locale.ENGLISH);
    calendar.clear();
    // java.time's proleptic year 0 is 1 BC, -1 is 2 BC, and so on
    final int year = local.getYear();
    calendar.set(Calendar.ERA, year > 0 ? GregorianCalendar.AD : GregorianCalendar.BC);
    calendar.set(Calendar.YEAR, year > 0 ? year : 1 - year);
    calendar.set(Calendar.MONTH, local.getMonthValue() - 1);
    calendar.set(Calendar.DAY_OF_MONTH, local.getDayOfMonth());
    calendar.set(Calendar.HOUR_OF_DAY, local.getHour());
    calendar.set(Calendar.MINUTE, local.getMinute());
    calendar.set(Calendar.SECOND, local.getSecond());
    calendar.set(Calendar.MILLISECOND, local.getNano() / 1_000_000);
    return calendar.getTime();
  }

  /**
   * Parses {@code valueAsString} with a schema pattern, answering {@code null} unless the pattern consumed the WHOLE
   * string. {@code SimpleDateFormat.parse(String)} stops at the first character it cannot use and reports success on
   * what it read, so the schema's default {@code yyyy-MM-dd HH:mm:ss} "successfully" parsed
   * {@code '2024-02-29 13:45:10.123456'} by throwing the fraction away - a silent precision loss that hid the same
   * defect issue #8090 reported as a silent NULL on the {@link LocalDateTime} path. A partial match now yields to the
   * shared {@link DateUtils#parseDateTime} chain, which does understand the fraction.
   * <p>
   * Locale.ENGLISH, not the JVM default: a schema pattern with a textual field (MMM, EEE) has to parse the same on
   * every server, exactly as DateUtils.getFormatter() pins it for the java.time paths (issues #7112, #7144).
   * SimpleDateFormat rather than a DateTimeFormatter here because this branch keeps SimpleDateFormat's lenient
   * resolution and its default-time-zone anchoring, which java.time does not reproduce.
   */
  private static Date parseFully(final String pattern, final String valueAsString, final TimeZone zoneOfZoneLessText) {
    final ParsePosition position = new ParsePosition(0);
    final SimpleDateFormat format = new SimpleDateFormat(pattern, Locale.ENGLISH);
    if (zoneOfZoneLessText != null)
      // a zone the text names itself still wins: the parser reads it over this one
      format.setTimeZone(zoneOfZoneLessText);
    final Date parsed = format.parse(valueAsString, position);
    return parsed != null && position.getIndex() == valueAsString.length() ? parsed : null;
  }

  /**
   * Last resort of {@link #convertToDate}: the shared {@link DateUtils#parseDateTime} chain, which accepts the ISO
   * forms and the SQL-timestamp spelling with a fractional second that {@code SimpleDateFormat} leaves unparsed.
   * This branch used to guess the format from the string's length and then, on a miss, fall off the end of the
   * method and let the caller's blanket handler answer {@code null} (issue #8090).
   * <p>
   * The result is anchored to the database's zone so it denotes the same instant {@code SimpleDateFormat} would
   * have produced for the same wall-clock, and its sub-millisecond digits are dropped because {@link Date} cannot
   * hold them.
   */
  private static Date dateFromSharedChain(final Database database, final String valueAsString, final ZoneId zoneOfZoneLessText) {
    // parseZonedDateTime for the same reason as the Instant branch: a Date is an instant, so an offset the value
    // carries is kept rather than swapped for the database's zone.
    //
    // ...without the schema patterns, though: convertToDate has already tried both, through SimpleDateFormat, which
    // is the parser a Date target is defined by (see the branch above). Letting the chain walk them a second time
    // with a DateTimeFormatter would be deterministic wasted work on the commonest DATETIME target, and a second
    // interpretation of the same pattern that could answer differently from the first. Only the ISO and
    // SQL-timestamp shapes are left to try here.
    return Date.from(DateUtils.parseZonedDateTime(database, valueAsString, false, zoneOfZoneLessText).toInstant());
  }

  /** A DATE property holds whole days, which a datetime-valued implementation of it must be truncated to (issue #9324). */
  private static ChronoUnit precisionOf(final Property property) {
    if (property.getType() == ZONED_DATETIME)
      return ChronoUnit.NANOS;
    return property.getType() == DATE ? ChronoUnit.DAYS : DateUtils.getPrecisionFromType(property.getType());
  }

  /**
   * Truncates a parsed datetime to the precision the target property declares, so a literal carrying more digits
   * than the column can hold reads back identically before and after a reload instead of briefly keeping digits the
   * serializer is about to drop. This mirrors what the {@link LocalDateTime}/{@link ZonedDateTime} value branches
   * already do; only the string branches were missing it. A no-op when the value is not bound to a property.
   */
  private static LocalDateTime truncateToPropertyPrecision(final LocalDateTime value, final Property property) {
    return property == null ? value : value.truncatedTo(precisionOf(property));
  }

  private static ZonedDateTime truncateToPropertyPrecision(final ZonedDateTime value, final Property property) {
    return property == null ? value : value.truncatedTo(precisionOf(property));
  }

  private static Instant truncateToPropertyPrecision(final Instant value, final Property property) {
    return property == null ? value : value.truncatedTo(precisionOf(property));
  }

  /** A primitive array of numbers (not {@code byte[]}, which is binary content, nor {@code boolean[]}/{@code char[]}). */
  public static boolean isPrimitiveNumberArray(final Object value) {
    return value instanceof long[] || value instanceof double[] || value instanceof int[] || value instanceof float[]
        || value instanceof short[];
  }

  /**
   * The list a JSON array is once its numbers are read one by one: a {@code long[]} gives an {@link Integer} for every element
   * that fits one, as the JSON parser answers a scalar number, and a {@link Long} for the others. Any other primitive array
   * is boxed as {@link #primitiveArrayToList} does.
   */
  public static List<Object> primitiveArrayToJsonList(final Object array) {
    if (array instanceof long[] longs) {
      final List<Object> list = new ArrayList<>(longs.length);
      for (final long v : longs)
        list.add(v >= Integer.MIN_VALUE && v <= Integer.MAX_VALUE ? (Object) (int) v : (Object) v);
      return list;
    }
    return primitiveArrayToList(array);
  }

  /**
   * Answers {@code value} with every {@code long[]}/{@code double[]} nested inside it turned into the list it stands for, or
   * {@code value} itself when it holds none. A primitive array is what a JSON parser configured for large numeric payloads
   * (the HTTP {@code params}, see {@code JSONObject.toMap(true)}) leaves at ANY depth of a request, while the stored value of a
   * list or map holds lists: the same value written as a literal or from Java is a list, and {@code =}, {@code .type()} and
   * {@code GROUP BY} tell the two apart (issue #10488). The array that IS the value is left alone: its target decides what it
   * becomes (a list, an {@code ARRAY_OF_FLOATS}). A query {@link Result} nested in the value is unwrapped by the same walk, as
   * {@link #toRecordValue} describes.
   * <p>
   * Only {@code long[]} and {@code double[]} are replaced: they are the two shapes {@code JSONArray.toPrimitiveNumericArrayOrNull}
   * produces, and the only ones a request can leave in a value. A new shape added there has to be added here.
   * <p>
   * Nothing is copied unless something is to be replaced, so the common case costs one walk over the nested containers and no
   * garbage. A container holding a replacement is copied, in the same family: a {@link List} to an {@link ArrayList}, a
   * {@link Set} to a {@link LinkedHashSet}, a {@link Map} to a {@link LinkedHashMap}. A sorted or otherwise special container
   * ({@code TreeMap}, {@code TreeSet}, a custom comparator) therefore loses its type and its ordering rule when it holds an
   * array, and keeps both when it does not; a stored value is read back as the plain family anyway.
   */
  public static Object unwrapNestedPrimitiveArrays(final Object value) {
    if (value instanceof Collection<?> collection)
      return holdsNestedPrimitiveArray(collection) ? rebuildWithoutPrimitiveArrays(collection) : value;
    if (value instanceof Map<?, ?> map)
      return holdsNestedPrimitiveArray(map.values()) ? rebuildWithoutPrimitiveArrays(map) : value;
    return value;
  }

  /**
   * What a value assigned to a record property is stored as, decided where the value enters the record and BEFORE the schema
   * conversion, so a declared property and an undeclared one receive the same value (issue #10737): a query {@link Result} is
   * unwrapped once into the record or the map it stands for ({@link BinaryTypes#unwrapResult}), whether it is the value or is
   * nested at any depth of a list or a map, and every nested {@code long[]}/{@code double[]} becomes the list it stands for
   * ({@link #unwrapNestedPrimitiveArrays}, issue #10488). The unwrap used to happen only in the serializer, below
   * {@code Type.convert}, which refused a {@code Result} assigned to a declared {@code LINK} or {@code EMBEDDED} property that
   * an undeclared one stored. The serializer keeps its own unwrap for the writers that serialize without a record.
   * <p>
   * A row that is not a record is stored as a copy of its map: the map a {@code Result} answers is its own content, which the
   * record must not share.
   */
  public static Object toRecordValue(final Object value) {
    if (value instanceof Result result)
      return toRecordValue(unwrapQueryResult(result));
    return unwrapNestedPrimitiveArrays(value);
  }

  private static Object unwrapQueryResult(final Result result) {
    final Object unwrapped = BinaryTypes.unwrapResult(result);
    if (unwrapped instanceof Map<?, ?> map)
      return new LinkedHashMap<>(map);
    // A ROW WITH NEITHER A RECORD NOR A CONTENT: THE EMPTY MAP IT STANDS FOR, AS THE SERIALIZER LABELS IT
    return unwrapped != null ? unwrapped : new LinkedHashMap<>();
  }

  private static boolean holdsNestedPrimitiveArray(final Collection<?> items) {
    for (final Object item : items) {
      // The scalars come first: the common content of a list is numbers and text, and a vector held as a list of floats runs
      // through here on every write
      if (item == null || item instanceof Number || item instanceof String)
        continue;
      // A QUERY RESULT NESTED IN A LIST OR A MAP IS UNWRAPPED BY THE SAME WALK (issue #10737), SO IT COSTS NOTHING MORE
      if (item instanceof long[] || item instanceof double[] || item instanceof Result)
        return true;
      if (item instanceof Collection<?> collection) {
        if (holdsNestedPrimitiveArray(collection))
          return true;
      } else if (item instanceof Map<?, ?> map && holdsNestedPrimitiveArray(map.values()))
        return true;
    }
    return false;
  }

  private static Object unwrapItem(final Object item) {
    if (item instanceof long[] || item instanceof double[])
      return primitiveArrayToJsonList(item);
    if (item instanceof Result result)
      return toRecordValue(unwrapQueryResult(result));
    return unwrapNestedPrimitiveArrays(item);
  }

  private static Object rebuildWithoutPrimitiveArrays(final Object container) {
    if (container instanceof Map<?, ?> map) {
      final Map<Object, Object> copy = new LinkedHashMap<>((int) (map.size() / 0.75f) + 1);
      for (final Map.Entry<?, ?> entry : map.entrySet())
        copy.put(entry.getKey(), unwrapItem(entry.getValue()));
      return copy;
    }

    final Collection<?> collection = (Collection<?>) container;
    final Collection<Object> copy =
        container instanceof Set<?> ? new LinkedHashSet<>((int) (collection.size() / 0.75f) + 1) : new ArrayList<>(collection.size());
    for (final Object item : collection)
      copy.add(unwrapItem(item));
    return copy;
  }

  /** Boxes the elements of a primitive array into a mutable list (the shape a collection target expects). */
  public static List<Object> primitiveArrayToList(final Object array) {
    final List<Object> list;
    switch (array) {
    case long[] longs -> {
      list = new ArrayList<>(longs.length);
      for (final long v : longs)
        list.add(v);
    }
    case double[] doubles -> {
      list = new ArrayList<>(doubles.length);
      for (final double v : doubles)
        list.add(v);
    }
    case float[] floats -> {
      list = new ArrayList<>(floats.length);
      for (final float v : floats)
        list.add(v);
    }
    case int[] ints -> {
      list = new ArrayList<>(ints.length);
      for (final int v : ints)
        list.add(v);
    }
    default -> {
      final int length = Array.getLength(array);
      list = new ArrayList<>(length);
      for (int i = 0; i < length; i++)
        list.add(Array.get(array, i));
    }
    }
    return list;
  }
}
