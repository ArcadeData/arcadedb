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
package com.arcadedb.utility;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryTypes;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.text.ParsePosition;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.Temporal;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.Calendar;
import java.util.Date;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class DateUtils {
  private static final long MICROS_PER_SECOND = TimeUnit.SECONDS.toMicros(1);

  public static final  String                                       DATE_TIME_ISO_8601_FORMAT = "yyyy-MM-dd'T'HH:mm:ssZ";
  public static final  long                                         MS_IN_A_DAY               = 24 * 60 * 60 * 1000L; // 86_400_000
  /**
   * The largest count of epoch days, either side of 1970, that every class a DATE can be held as can hold: a
   * {@code java.util.Date} and a {@code Calendar} keep a day as the epoch milliseconds of its UTC midnight in a {@code long}, so
   * this is {@code Long.MAX_VALUE / MS_IN_A_DAY}, the year 292,278,994 (a {@code LocalDate} reaches 3.4 times further). See
   * {@link #dateNumberToEpochDays(long)}.
   */
  public static final  long                                         MAX_DATE_DAY_COUNT        = Math.floorDiv(Long.MAX_VALUE, MS_IN_A_DAY);
  /**
   * The timestamp in every generated file name (backup and export archives). Pinned to {@link Locale#ROOT} so the name
   * is Gregorian with ASCII digits whatever the JVM's default locale: the server's backup retention parses these names
   * back and orders them, and a locale-formatted name was either misdated (th-TH's Buddhist year) or unreadable
   * (ar-EG's digits) to it (issue #8301). One shared constant so no generator can drift from the others.
   */
  public static final  DateTimeFormatter                            FILE_NAME_TIMESTAMP         = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmssSSS", Locale.ROOT);
  /**
   * {@link #FILE_NAME_TIMESTAMP} at second precision, for log and profiler files rotated by name order.
   */
  public static final  DateTimeFormatter                            FILE_NAME_TIMESTAMP_SECONDS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss", Locale.ROOT);
  private static final ZoneId                                       UTC_ZONE_ID               = ZoneOffset.UTC;
  private static final ConcurrentHashMap<String, DateTimeFormatter> CACHED_FORMATTERS         = new ConcurrentHashMap<>();
  /**
   * Ceiling on {@link #CACHED_FORMATTERS}. The cache exists for the handful of patterns a schema and the built-in
   * formats produce, which is why an unbounded map was fine while every key came from inside. The SQL {@code date()}
   * function passes the CALLER's format straight through, so a client sending distinct patterns could grow it without
   * bound (issue #6388). Past the ceiling a formatter is still built and returned - it is simply not remembered.
   */
  private static final int                                          MAX_CACHED_FORMATTERS     = 1_000;
  /**
   * The read formatters of {@link #getFractionTolerantFormatter}, keyed and bounded as {@link #CACHED_FORMATTERS} is. Empty for a
   * pattern that has no place for a fraction.
   */
  private static final ConcurrentHashMap<String, Optional<DateTimeFormatter>> CACHED_FRACTION_TOLERANT_FORMATTERS = new ConcurrentHashMap<>();

  /**
   * The built-in patterns, so a schema still on them can skip a walk whose answer {@link #SPACE_SEPARATED_DATE_TIME}
   * already gives. Read from {@link GlobalConfiguration} rather than restated, so the two cannot drift apart.
   */
  private static final String                                       DEFAULT_DATE_TIME_FORMAT  = (String) GlobalConfiguration.DATE_TIME_FORMAT.getDefValue();
  private static final String                                       DEFAULT_DATE_FORMAT       = (String) GlobalConfiguration.DATE_FORMAT.getDefValue();

  /**
   * Last-resort parser for the SQL-timestamp spelling that none of the strict ISO formats accept: an ISO date, a
   * <em>space</em> separator, a time, and - the part that made issue #8090 a silent data loss - an arbitrary
   * fractional-second field. That is exactly what {@code psqlodbc} renders a bound timestamp in and what PostgreSQL
   * itself prints, so every PostgreSQL-wire client binding a timestamp against a sub-second-precision property used
   * to write nothing at all: no strict format matched, the schema's default {@code yyyy-MM-dd HH:mm:ss} left the
   * {@code .123456} unparsed, and the resulting exception degraded to {@code null}.
   * <p>
   * The whole time part, the seconds, the fraction and a trailing offset are each optional, and the offset is
   * accepted in all three widths PostgreSQL emits ({@code +01}, {@code +0100}, {@code +01:00}, plus {@code Z}), so
   * one formatter covers a bare {@code date}, a {@code timestamp} and a {@code timestamptz} rendering - which is
   * also why it subsumes the string-length guessing the no-database paths used to do. It is only ever consulted
   * after the strict ISO formats and after the schema's own patterns, so it can widen what is accepted but never
   * reinterpret a string that already parsed.
   * <p>
   * The fraction is nested INSIDE the optional seconds section, and the offset inside the optional time, rather than
   * beside them, so the grammar is exactly what the sentence above says: a fractional second only where there is a
   * second to qualify, and an offset only where there is a time for it to offset. A stray
   * {@code '2024-02-29 13:45.123456'} is refused rather than quietly read as 13:45:00.123456, and a bare
   * {@code '2024-02-29+01:00'} rather than as midnight in that offset.
   * <p>
   * Resolved {@link ResolverStyle#STRICT STRICT}ly, like the ISO formats it follows: a formatter built here does not
   * inherit the resolver style of the {@link DateTimeFormatter#ISO_LOCAL_DATE} it appends, so it resolved SMARTly and
   * moved {@code 2021-02-30} to {@code 2021-02-28} instead of refusing it (issue #10206).
   */
  private static final DateTimeFormatter                            SPACE_SEPARATED_DATE_TIME = new DateTimeFormatterBuilder()//
      .append(DateTimeFormatter.ISO_LOCAL_DATE)//
      // A bare date followed by a zone ("2024-05-06 +01", what pgjdbc sends for a java.sql.Date, issue #11389). Each form
      // needs a MANDATORY offset so it cannot match a string with a time, whose digits are not an offset, and rolls back when not.
      .optionalStart().appendLiteral(' ').appendPattern("XXX").optionalEnd()//
      .optionalStart().appendLiteral(' ').appendPattern("X").optionalEnd()//
      .optionalStart()//
      .appendLiteral(' ')//
      .appendValue(ChronoField.HOUR_OF_DAY, 2)//
      .appendLiteral(':')//
      .appendValue(ChronoField.MINUTE_OF_HOUR, 2)//
      .optionalStart().appendLiteral(':').appendValue(ChronoField.SECOND_OF_MINUTE, 2)//
      .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).optionalEnd()//
      .appendPattern("[XXX][XX][X]")// already optional: the brackets ARE the optional sections
      .optionalEnd()//
      .parseDefaulting(ChronoField.HOUR_OF_DAY, 0)//
      .parseDefaulting(ChronoField.MINUTE_OF_HOUR, 0)//
      .parseDefaulting(ChronoField.SECOND_OF_MINUTE, 0)//
      .toFormatter(Locale.ENGLISH)//
      .withResolverStyle(ResolverStyle.STRICT);

  public static Object dateTime(final Database database, final long timestamp, final ChronoUnit sourcePrecision,
      final Class dateTimeImplementation, final ChronoUnit destinationPrecision) {
    final long convertedTimestamp = convertTimestamp(timestamp, sourcePrecision, destinationPrecision);

    final Object value;
    if (dateTimeImplementation.equals(Date.class)) {
      if (destinationPrecision == ChronoUnit.MICROS || destinationPrecision == ChronoUnit.NANOS)
        throw new IllegalArgumentException(
            "java.util.Date implementation cannot handle datetime with precision " + destinationPrecision);
      // #8253: java.util.Date's constructor always takes MILLIS since the epoch, regardless of destinationPrecision
      value = new Date(destinationPrecision == ChronoUnit.SECONDS ? TimeUnit.SECONDS.toMillis(convertedTimestamp) : convertedTimestamp);
    } else if (dateTimeImplementation.equals(Calendar.class)) {
      if (destinationPrecision == ChronoUnit.MICROS || destinationPrecision == ChronoUnit.NANOS)
        throw new IllegalArgumentException(
            "java.util.Calendar implementation cannot handle datetime with precision " + destinationPrecision);
      value = Calendar.getInstance(database.getSchema().getTimeZone());
      // #8253: setTimeInMillis() always takes MILLIS since the epoch, regardless of destinationPrecision
      ((Calendar) value).setTimeInMillis(destinationPrecision == ChronoUnit.SECONDS ? TimeUnit.SECONDS.toMillis(convertedTimestamp) : convertedTimestamp);
    } else if (dateTimeImplementation.equals(LocalDateTime.class)) {
      if (destinationPrecision.equals(ChronoUnit.SECONDS))
        value = LocalDateTime.ofInstant(Instant.ofEpochSecond(convertedTimestamp), UTC_ZONE_ID);
      else if (destinationPrecision.equals(ChronoUnit.MILLIS))
        value = LocalDateTime.ofInstant(Instant.ofEpochMilli(convertedTimestamp), UTC_ZONE_ID);
      else if (destinationPrecision.equals(ChronoUnit.MICROS))
        value = LocalDateTime.ofInstant(Instant.ofEpochSecond(Math.floorDiv(convertedTimestamp, MICROS_PER_SECOND),
            TimeUnit.MICROSECONDS.toNanos(Math.floorMod(convertedTimestamp, MICROS_PER_SECOND))), UTC_ZONE_ID);
      else if (destinationPrecision.equals(ChronoUnit.NANOS))
        value = LocalDateTime.ofInstant(Instant.ofEpochSecond(0L, convertedTimestamp), UTC_ZONE_ID);
      else
        value = 0;
    } else if (dateTimeImplementation.equals(ZonedDateTime.class)) {
      if (destinationPrecision.equals(ChronoUnit.SECONDS))
        value = ZonedDateTime.ofInstant(Instant.ofEpochSecond(convertedTimestamp), UTC_ZONE_ID);
      else if (destinationPrecision.equals(ChronoUnit.MILLIS))
        value = ZonedDateTime.ofInstant(Instant.ofEpochMilli(convertedTimestamp), UTC_ZONE_ID);
      else if (destinationPrecision.equals(ChronoUnit.MICROS))
        value = ZonedDateTime.ofInstant(Instant.ofEpochSecond(Math.floorDiv(convertedTimestamp, MICROS_PER_SECOND),
            TimeUnit.MICROSECONDS.toNanos(Math.floorMod(convertedTimestamp, MICROS_PER_SECOND))), UTC_ZONE_ID);
      else if (destinationPrecision.equals(ChronoUnit.NANOS))
        value = ZonedDateTime.ofInstant(Instant.ofEpochSecond(0L, convertedTimestamp), UTC_ZONE_ID);
      else
        value = 0;
    } else if (dateTimeImplementation.equals(Instant.class)) {
      if (destinationPrecision.equals(ChronoUnit.SECONDS))
        value = Instant.ofEpochSecond(convertedTimestamp);
      else if (destinationPrecision.equals(ChronoUnit.MILLIS))
        value = Instant.ofEpochMilli(convertedTimestamp);
      else if (destinationPrecision.equals(ChronoUnit.MICROS))
        value = Instant.ofEpochSecond(Math.floorDiv(convertedTimestamp, MICROS_PER_SECOND),
            TimeUnit.MICROSECONDS.toNanos(Math.floorMod(convertedTimestamp, MICROS_PER_SECOND)));
      else if (destinationPrecision.equals(ChronoUnit.NANOS))
        value = Instant.ofEpochSecond(0L, convertedTimestamp);
      else
        value = 0;
    } else
      throw new SerializationException(
          "Error on deserialize datetime. Configured class '" + dateTimeImplementation + "' is not supported");
    return value;
  }

  public static Object date(final Database database, final long timestamp, final Class dateImplementation) {
    final Object value;
    if (dateImplementation.equals(Date.class))
      value = new Date(timestamp * MS_IN_A_DAY);
    else if (dateImplementation.equals(Calendar.class)) {
      value = Calendar.getInstance(database.getSchema().getTimeZone());
      ((Calendar) value).setTimeInMillis(timestamp * MS_IN_A_DAY);
    } else if (dateImplementation.equals(LocalDate.class)) {
      value = LocalDate.ofEpochDay(timestamp);
    } else if (dateImplementation.equals(LocalDateTime.class)) {
      // A DATE stores a count of DAYS, as every other arm reads it (issue #9324): midnight UTC on that day
      value = LocalDate.ofEpochDay(timestamp).atStartOfDay();
    } else
      throw new SerializationException("Error on deserialize date. Configured class '" + dateImplementation + "' is not supported");
    return value;
  }

  /**
   * The count of epoch days a number WRITTEN into a DATE stands for, the same whatever class holds the DATE ({@code LocalDate},
   * {@code java.util.Date}, {@code Calendar} or {@code LocalDateTime}, issues #10910 and #11025), read in this order:
   * <ol>
   *   <li>the epoch MILLISECONDS of a UTC midnight are that day. A DATE is a count of days on disk and on the remote client's
   *   record wire (#4601), but a {@code LocalDate} travelling as a query parameter, or a date sent by an HTTP client, is written
   *   as the milliseconds of its UTC midnight ({@code JSONObject}, #9037), and nothing on the way tells the two apart. The only
   *   day counts this reading takes away are the multiples of 86,400,000 days, all of them more than 236,000 years away from
   *   1970; zero is the same day either way (issue #10865);</li>
   *   <li>any other number up to {@link #MAX_DATE_DAY_COUNT} either side of zero is a count of days;</li>
   *   <li>a number past that is no day count every class of a DATE can hold, so it is the epoch milliseconds it is (a "now" in
   *   milliseconds is such a number) and stands for the UTC day those milliseconds fall in, as a {@code java.util.Date} written
   *   into a DATE does (see {@link #isDateNumberMillis(long)}).</li>
   * </ol>
   * The reading has a window: a non-midnight milliseconds value small enough to be a day count (below about 1.07e11, that is
   * before 1973-05-21 as milliseconds) is a day count. The bound of the second rule is the one every class can hold, not the
   * larger one of {@code LocalDate}: bounding it there let a {@code LocalDate} store as a day of the year 547 million what a
   * {@code java.util.Date} refused, and what was the milliseconds of a day of 1976 (issue #11025).
   * {@code Type} applies it to a value WRITTEN into a DATE property only, never to a comparison.
   *
   * @param number a count of epoch days, or epoch milliseconds
   *
   * @return the count of epoch days, within {@link #MAX_DATE_DAY_COUNT} of zero
   *
   * @throws IllegalArgumentException for milliseconds whose day is before the first one a {@code java.util.Date} can hold
   *                                  (within about 300 days of {@code Long.MIN_VALUE}): refused whatever class holds the DATE
   */
  public static long dateNumberToEpochDays(final long number) {
    // floorMod/floorDiv for the house rule (#7638); on an exact multiple they answer what '%' and '/' would
    if (number != 0 && Math.floorMod(number, MS_IN_A_DAY) == 0)
      return Math.floorDiv(number, MS_IN_A_DAY);
    if (number >= -MAX_DATE_DAY_COUNT && number <= MAX_DATE_DAY_COUNT)
      return number;
    final long days = Math.floorDiv(number, MS_IN_A_DAY);
    if (days < -MAX_DATE_DAY_COUNT)
      throw new IllegalArgumentException("Date value " + number + " is outside the supported range");
    return days;
  }

  /**
   * True when {@link #dateNumberToEpochDays(long)} reads {@code number} as epoch milliseconds that are not a UTC midnight (its
   * third rule): a {@code java.util.Date}, {@code Calendar} or {@code LocalDateTime} holding the DATE keeps that instant, time of
   * day included, as it always did, and what is stored is its day, the one every class reads (issue #11025).
   */
  public static boolean isDateNumberMillis(final long number) {
    return number < -MAX_DATE_DAY_COUNT || number > MAX_DATE_DAY_COUNT;
  }

  /**
   * Converts a temporal value to the number of days since the epoch, the canonical encoding for the
   * {@link com.arcadedb.schema.Type#DATE} type both on disk and on the remote JSON wire. Mirrors the
   * {@code TYPE_DATE} branch of the binary serializer so the remote path and the embedded binary path
   * agree: a {@code java.util.Date} written to a DATE property over the remote client used to be
   * serialized as epoch milliseconds, which the server then decoded as epoch days, silently losing the
   * value (issue #4601).
   */
  public static Long dateToEpochDays(final Object value) {
    return switch (value) {
      case null -> null;
      case LocalDate localDate -> localDate.toEpochDay();
      case LocalDateTime localDateTime -> localDateTime.toLocalDate().toEpochDay();
      // floorDiv, NOT '/': integer division truncates TOWARDS ZERO, so any pre-epoch instant that is not exactly
      // midnight lands on the day AFTER the one it belongs to - 1969-12-31T12:00Z became day 0, 1970-01-01. Every
      // other arm here floors (LocalDate.toEpochDay and friends), and so does the DATE branch of BinarySerializer
      // since #7638, so these two were the ones left disagreeing with the rest (found in review).
      case Date date -> Math.floorDiv(date.getTime(), MS_IN_A_DAY);
      case Calendar calendar -> Math.floorDiv(calendar.getTimeInMillis(), MS_IN_A_DAY);
      case Instant instant -> instant.atZone(UTC_ZONE_ID).toLocalDate().toEpochDay();
      case ZonedDateTime zonedDateTime -> zonedDateTime.toLocalDate().toEpochDay();
      case Number number -> numberToEpochUnits(number);
      default ->
          throw new IllegalArgumentException("Cannot convert value of type '" + value.getClass() + "' to epoch days for a DATE value");
    };
  }

  /**
   * Reads a {@link Number} holding a count of epoch units (days, seconds, millis, micros or nanos - whatever the caller
   * reads it as) as a {@code long}, the one place every date/time conversion in this class turns a number into an
   * instant (issue #8216).
   * <p>
   * {@link Number#longValue()} is wrong for this in three ways, each of them silent:
   * <ul>
   * <li>a fractional value is truncated TOWARD ZERO, which for a pre-epoch instant is the LATER unit: {@code -1.5}
   * millis is an instant inside millisecond {@code -2}, not {@code -1}. The value is FLOORED instead - the unit that
   * contains the instant - which is also what {@link Instant#toEpochMilli()} and {@code Math.floorDiv} (#6824) do. A
   * fractional value is kept rather than refused because it is a real instant, and a common one: a client computing
   * millis as {@code time.time() * 1000} (Python) or {@code performance.timeOrigin + performance.now()} (JavaScript)
   * sends one;</li>
   * <li>{@code NaN} becomes {@code 0} - the epoch, a real instant that means something else (the #8152 trap), and
   * an infinity saturates to {@link Long#MAX_VALUE}/{@link Long#MIN_VALUE}: all three are refused;</li>
   * <li>a {@link BigInteger}/{@link BigDecimal} outside the {@code long} range WRAPS to an unrelated instant, and a
   * {@code double} outside it saturates: both are refused.</li>
   * </ul>
   *
   * @throws IllegalArgumentException when the number is not finite or outside the {@code long} range
   */
  public static long numberToEpochUnits(final Number number) {
    return switch (number) {
      // INTEGRAL: longValue() IS EXACT
      case Long l -> l;
      case Integer i -> i;
      case Short s -> s;
      case Byte b -> b;
      case AtomicLong a -> a.get();
      case AtomicInteger a -> a.get();
      case BigInteger bigInteger -> {
        if (bigInteger.bitLength() > 63)
          throw new IllegalArgumentException("Timestamp value " + bigInteger + " is outside the supported range");
        yield bigInteger.longValue();
      }
      case BigDecimal bigDecimal -> {
        try {
          yield floorOrBeyondLong(bigDecimal).longValueExact();
        } catch (final ArithmeticException e) {
          throw new IllegalArgumentException("Timestamp value " + bigDecimal + " is outside the supported range");
        }
      }
      // Double, Float and any other Number: read through the double value, floored, a non-finite one refused
      default -> floorToLong(number.doubleValue());
    };
  }

  private static long floorToLong(final double value) {
    // -2^63 is exactly representable as a double and 2^63 is the first double past Long.MAX_VALUE, so this range check
    // is exact: anything that passes floors to a value (long) holds without saturating
    if (Double.isNaN(value) || Double.isInfinite(value))
      throw new IllegalArgumentException("Timestamp value " + value + " is not a finite number");
    final double floored = Math.floor(value);
    if (floored < -0x1p63 || floored >= 0x1p63)
      throw new IllegalArgumentException("Timestamp value " + value + " is outside the supported range");
    return (long) floored;
  }

  public static Long dateTimeToTimestamp(final Object value, final ChronoUnit precisionToUse) {
    return dateTimeToTimestamp(null, value, precisionToUse);
  }

  /**
   * Database-aware overload: when {@code value} is a {@link String}, the schema-configured
   * date/time formats are tried as fallbacks after ISO-8601, mirroring the vertex path in
   * {@code Type.convert}. Used by the binary serializer (and thus by GraphBatch's edge bulk
   * path) so that vertex and edge ingestion accept the same set of inputs - issue #4142.
   */
  public static Long dateTimeToTimestamp(final Database database, final Object value, final ChronoUnit precisionToUse) {
    if (value == null)
      return null;

    final long timestamp;
    if (value instanceof Date date) {
      // WRITE MILLISECONDS
      timestamp = convertTimestamp(date.getTime(), ChronoUnit.MILLIS, precisionToUse);
    } else if (value instanceof Calendar calendar)
      // WRITE MILLISECONDS
      timestamp = convertTimestamp(calendar.getTimeInMillis(), ChronoUnit.MILLIS, precisionToUse);
    else if (value instanceof LocalDateTime localDateTime) {
      if (precisionToUse.equals(ChronoUnit.SECONDS))
        timestamp = localDateTime.toInstant(ZoneOffset.UTC).getEpochSecond();
      else if (precisionToUse.equals(ChronoUnit.MILLIS))
        timestamp = saturatedUnits(localDateTime.toEpochSecond(ZoneOffset.UTC), localDateTime.getNano(), 1_000L);
      else if (precisionToUse.equals(ChronoUnit.MICROS))
        timestamp = saturatedUnits(localDateTime.toEpochSecond(ZoneOffset.UTC), localDateTime.getNano(), 1_000_000L);
      else if (precisionToUse.equals(ChronoUnit.NANOS))
        timestamp = saturatedUnits(localDateTime.toEpochSecond(ZoneOffset.UTC), localDateTime.getNano(), 1_000_000_000L);
      else
        // NOT SUPPORTED
        timestamp = 0;
    } else if (value instanceof LocalDate localDate) {
      // From the epoch second, which every LocalDate has (the epoch day times 86,400 cannot overflow). TimeUnit.convert()
      // SATURATES to Long.MAX_VALUE/MIN_VALUE on overflow instead of silently wrapping, unlike a raw `* 1_000_000L`
      // multiplication (issue #5625); toEpochMilli() threw instead, past year 292278993 either way (issue #11625)
      final long epochSecond = localDate.toEpochDay() * 86_400L;
      if (precisionToUse.equals(ChronoUnit.SECONDS))
        timestamp = epochSecond;
      else if (precisionToUse.equals(ChronoUnit.MILLIS))
        timestamp = TimeUnit.MILLISECONDS.convert(epochSecond, TimeUnit.SECONDS);
      else if (precisionToUse.equals(ChronoUnit.MICROS))
        timestamp = TimeUnit.MICROSECONDS.convert(epochSecond, TimeUnit.SECONDS);
      else if (precisionToUse.equals(ChronoUnit.NANOS))
        timestamp = TimeUnit.NANOSECONDS.convert(epochSecond, TimeUnit.SECONDS);
      else
        // NOT SUPPORTED
        timestamp = 0;
    } else if (value instanceof ZonedDateTime zonedDateTime) {
      if (precisionToUse.equals(ChronoUnit.SECONDS))
        timestamp = zonedDateTime.toInstant().getEpochSecond();
      else if (precisionToUse.equals(ChronoUnit.MILLIS))
        timestamp = saturatedUnits(zonedDateTime.toEpochSecond(), zonedDateTime.getNano(), 1_000L);
      else if (precisionToUse.equals(ChronoUnit.MICROS))
        timestamp = saturatedUnits(zonedDateTime.toEpochSecond(), zonedDateTime.getNano(), 1_000_000L);
      else if (precisionToUse.equals(ChronoUnit.NANOS))
        timestamp = saturatedUnits(zonedDateTime.toEpochSecond(), zonedDateTime.getNano(), 1_000_000_000L);
      else
        // NOT SUPPORTED
        timestamp = 0;
    } else if (value instanceof OffsetDateTime offsetDateTime) {
      if (precisionToUse.equals(ChronoUnit.SECONDS))
        timestamp = offsetDateTime.toInstant().getEpochSecond();
      else if (precisionToUse.equals(ChronoUnit.MILLIS))
        timestamp = saturatedUnits(offsetDateTime.toEpochSecond(), offsetDateTime.getNano(), 1_000L);
      else if (precisionToUse.equals(ChronoUnit.MICROS))
        timestamp = saturatedUnits(offsetDateTime.toEpochSecond(), offsetDateTime.getNano(), 1_000_000L);
      else if (precisionToUse.equals(ChronoUnit.NANOS))
        timestamp = saturatedUnits(offsetDateTime.toEpochSecond(), offsetDateTime.getNano(), 1_000_000_000L);
      else
        // NOT SUPPORTED
        timestamp = 0;
    } else if (value instanceof Instant instant) {
      if (precisionToUse.equals(ChronoUnit.SECONDS))
        timestamp = instant.getEpochSecond();
      else if (precisionToUse.equals(ChronoUnit.MILLIS))
        timestamp = saturatedUnits(instant.getEpochSecond(), instant.getNano(), 1_000L);
      else if (precisionToUse.equals(ChronoUnit.MICROS))
        timestamp = saturatedUnits(instant.getEpochSecond(), instant.getNano(), 1_000_000L);
      else if (precisionToUse.equals(ChronoUnit.NANOS))
        timestamp = saturatedUnits(instant.getEpochSecond(), instant.getNano(), 1_000_000_000L);
      else
        // NOT SUPPORTED
        timestamp = 0;
    } else if (value instanceof Number number)
      timestamp = numberToEpochUnits(number);
    else if (value instanceof String string) {
      if (FileUtils.isLong(string))
        timestamp = Long.parseLong(string);
      else
        return dateTimeToTimestamp(database, parseDateTime(database, string), precisionToUse);
    } else {
      // Checked last so the engine's own types pay nothing for it (issue #10441). The recursion is one level deep: the
      // unwrapped value is always a java.time type, which one of the branches above answers
      final Object unwrapped = unwrapCypherTemporal(value);
      // UNSUPPORTED
      return unwrapped != null ? dateTimeToTimestamp(database, unwrapped, precisionToUse) : null;
    }

    return timestamp;
  }

  /**
   * {@link #dateTimeToTimestamp(Database, Object, ChronoUnit)} for a value about to be STORED: an instant the precision
   * cannot represent is refused rather than saturated to {@link Long#MAX_VALUE}/{@link Long#MIN_VALUE} (issue #9725).
   * <p>
   * The saturating conversion exists for comparisons (issue #5625): two instants both past the representable range still
   * order correctly against everything inside it. Stored, the same saturated value is a different instant - a DATETIME_NANOS
   * property set to the year 2500 read back as 2262-04-11 - so a write path asks this one, and the caller gets the error.
   *
   * @throws IllegalArgumentException when the instant is outside what {@code precisionToUse} can represent in a {@code long}
   */
  public static Long dateTimeToTimestampExact(final Database database, final Object value, final ChronoUnit precisionToUse) {
    // One conversion, done with exact arithmetic: the same epoch counts dateTimeToTimestamp answers wherever those fit a long,
    // since a write path runs it once per stored value
    final long unitsPerSecond = switch (precisionToUse) {
      case SECONDS -> 1L;
      case MILLIS -> 1_000L;
      case MICROS -> 1_000_000L;
      case NANOS -> 1_000_000_000L;
      default -> 0L;
    };
    if (unitsPerSecond == 0L)
      return dateTimeToTimestamp(database, value, precisionToUse);
    try {
      return switch (value) {
        case null -> null;
        // millisecond types: narrowed by flooring as convertTimestamp narrows them, widened exactly
        case Date date -> millisToUnit(date.getTime(), unitsPerSecond);
        case Calendar calendar -> millisToUnit(calendar.getTimeInMillis(), unitsPerSecond);
        case LocalDateTime localDateTime -> secondsToUnit(localDateTime.toEpochSecond(ZoneOffset.UTC), localDateTime.getNano(), unitsPerSecond);
        case LocalDate localDate -> Math.multiplyExact(Math.multiplyExact(localDate.toEpochDay(), 86_400L), unitsPerSecond);
        case ZonedDateTime zonedDateTime -> secondsToUnit(zonedDateTime.toEpochSecond(), zonedDateTime.getNano(), unitsPerSecond);
        case OffsetDateTime offsetDateTime -> secondsToUnit(offsetDateTime.toEpochSecond(), offsetDateTime.getNano(), unitsPerSecond);
        case Instant instant -> secondsToUnit(instant.getEpochSecond(), instant.getNano(), unitsPerSecond);
        // already a count in the target unit, as dateTimeToTimestamp reads it
        case Number number -> numberToEpochUnits(number);
        case String string -> FileUtils.isLong(string) ? Long.parseLong(string) :
            dateTimeToTimestampExact(database, parseDateTime(database, string), precisionToUse);
        default -> {
          // one level of recursion at most: the unwrapped value is a java.time type a case above answers (issue #10441)
          final Object unwrapped = unwrapCypherTemporal(value);
          yield unwrapped != null ? dateTimeToTimestampExact(database, unwrapped, precisionToUse) : null;
        }
      };
    } catch (final ArithmeticException e) {
      throw new IllegalArgumentException("Date/time value " + value + " is outside the range a " + precisionToUse.toString()
          .toLowerCase(Locale.ENGLISH) + "-precision timestamp can represent");
    }
  }

  /**
   * The {@code java.time} value inside an openCypher temporal that names a moment - {@code datetime()},
   * {@code localdatetime()} and {@code date()} - or {@code null} for anything else, a time of day and a duration
   * included, since neither is a point on the timeline. Cypher hands its own wrappers to every SQL function it calls,
   * and a property it wrote reads back as one, so without this every date/time conversion refused the values Cypher
   * itself produces (issue #10441).
   */
  private static Object unwrapCypherTemporal(final Object value) {
    return switch (value) {
      case CypherDateTime dateTime -> dateTime.getValue();
      case CypherLocalDateTime localDateTime -> localDateTime.getValue();
      case CypherDate date -> date.getValue();
      default -> null;
    };
  }

  /**
   * Epoch seconds plus a nanosecond fraction as a count of the unit {@code unitsPerSecond} names, refusing an overflow. The
   * fraction is never negative, so for a second before the epoch the count is {@code (second + 1) * units + (fraction - units)}:
   * multiplying the second itself overflowed for the one second that straddles {@code Long.MIN_VALUE}, whose later part still fits.
   */
  private static long secondsToUnit(final long epochSecond, final int nanoOfSecond, final long unitsPerSecond) {
    final long fraction = nanoOfSecond / (1_000_000_000L / unitsPerSecond);
    if (epochSecond < 0)
      return Math.addExact(Math.multiplyExact(epochSecond + 1, unitsPerSecond), fraction - unitsPerSecond);
    return Math.addExact(Math.multiplyExact(epochSecond, unitsPerSecond), fraction);
  }

  /**
   * {@link #secondsToUnit} for a comparison: a count that does not fit a {@code long} saturates to {@link Long#MAX_VALUE} or
   * {@link Long#MIN_VALUE}, so two instants both past the range still order correctly against everything inside it, a far-future
   * sentinel date included (issue #5625). Adding the fraction to an already saturated count wrapped it past the other end.
   */
  private static long saturatedUnits(final long epochSecond, final int nanoOfSecond, final long unitsPerSecond) {
    try {
      return secondsToUnit(epochSecond, nanoOfSecond, unitsPerSecond);
    } catch (final ArithmeticException e) {
      return epochSecond < 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
    }
  }

  /** Epoch millis as a count of the unit {@code unitsPerSecond} names: seconds floored, finer units exactly. */
  private static long millisToUnit(final long millis, final long unitsPerSecond) {
    if (unitsPerSecond == 1L)
      return Math.floorDiv(millis, 1_000L);
    return Math.multiplyExact(millis, unitsPerSecond / 1_000L);
  }

  /**
   * THE one converter from any of the engine's date/time representations to epoch milliseconds. Accepts everything
   * {@link #dateTimeToTimestamp(Object, ChronoUnit)} accepts - {@link Date}, {@link Calendar}, {@link LocalDateTime},
   * {@link LocalDate}, {@link ZonedDateTime}, {@link OffsetDateTime}, {@link Instant}, {@link Number}, a
   * {@link String} in any format the engine parses, and the openCypher {@link CypherDateTime},
   * {@link CypherLocalDateTime} and {@link CypherDate} (issue #10441) - reading a zone-less value at UTC, which is how
   * the engine's own DATETIME representation is anchored.
   * <p>
   * #8152: three near-copies of this conversion lived in three packages, each covering a different subset of the
   * types, and a {@code return 0} / {@code return Long.MIN_VALUE} fall-through for the rest. When
   * {@code ts.timeBucket()} changed its return type from {@link Date} to {@link LocalDateTime} (#7610, #4385) the
   * change reached only some of them, and the continuous-aggregate refresher silently read every bucket as the epoch
   * - a value indistinguishable from "no watermark yet" - so its watermark never advanced and every refresh appended
   * a second copy of the whole aggregate. A SILENT SENTINEL IS WHAT TURNED A TYPE CHANGE INTO A DATA DEFECT, so this
   * one throws on a type it does not know rather than answering with a number that means something else.
   * <p>
   * A bare numeric {@link String} has its own epoch precision inferred from its digit count
   * ({@link #dateTimeToTimestampInferringStringPrecision}), because every caller here is asking for an ABSOLUTE
   * MOMENT - a bucket boundary, a time-range bound - which is the reading {@code BinaryComparator} already uses for
   * the same string (#5956). Taking the raw digits as milliseconds instead would make a pushed-down range bound
   * disagree with the generic filter evaluating the very same predicate.
   *
   * @throws IllegalArgumentException when {@code value} is {@code null}, or of a type that carries no date/time
   */
  public static long toEpochMillis(final Object value) {
    if (value == null)
      throw new IllegalArgumentException("Cannot convert a null value to a timestamp");
    final Long millis = value instanceof String
        ? dateTimeToTimestampInferringStringPrecision(value, ChronoUnit.MILLIS)
        : dateTimeToTimestamp(null, value, ChronoUnit.MILLIS);
    if (millis == null)
      throw new IllegalArgumentException(
          "Cannot convert value of type '" + value.getClass().getName() + "' to a timestamp in milliseconds");
    return millis;
  }

  /**
   * Like {@link #dateTimeToTimestamp(Object, ChronoUnit)}, except a bare numeric {@link String} has its own epoch
   * precision inferred from its digit count and converted to {@code precisionToUse}, instead of its raw digits
   * being assumed to already be at {@code precisionToUse}.
   * <p>
   * This distinction matters because {@code dateTimeToTimestamp}'s numeric-string handling is shared by two
   * semantically different callers: {@link com.arcadedb.serializer.BinaryComparator}'s {@code TYPE_DATE}/
   * {@code TYPE_DATETIME*} branch, where the string represents an independent absolute moment being compared
   * against another date/time value - use this method there - and {@code MathExpression}'s date {@code +}/{@code -}
   * arithmetic, where a numeric operand represents a raw duration/offset count to add at the date's own precision
   * (e.g. {@code date + '10'} meaning "10 units of the date's precision"), for which digit count carries no
   * meaning and {@code dateTimeToTimestamp} must keep its original raw-digits behavior.
   * <p>
   * Without this, a numeric string holding a <em>different</em> precision than whatever the comparison settled on
   * (e.g. a nanos-epoch string compared against a {@link Date}/{@link Calendar} operand, which forces
   * {@code MILLIS}) was misinterpreted by orders of magnitude instead of being converted (issue #5956).
   */
  public static Long dateTimeToTimestampInferringStringPrecision(final Object value, final ChronoUnit precisionToUse) {
    if (value instanceof String string && FileUtils.isLong(string)) {
      final long rawValue = Long.parseLong(string);
      return convertTimestamp(rawValue, inferEpochPrecision(rawValue), precisionToUse);
    }
    return dateTimeToTimestamp(value, precisionToUse);
  }

  /**
   * The date-time a bare numeric string names when it is ORDERED against a date-time of class {@code dateTimeClass}: an epoch count
   * whose precision its digit count tells, read exactly as {@link com.arcadedb.serializer.BinaryComparator#compareTo(Object, Object)}
   * reads it through {@link #epochCountAsInstant} (issue #5956). An index range bound of a DATETIME key is
   * converted with this, so the lookup answers what the scan of the same comparison answers (issue #12936): {@code Type.convert}
   * leaves such a string as it is for a {@link LocalDateTime} or {@link Instant} key, deliberately (an all-digits string is
   * refused on write, #9110), and the lookup matched nothing.
   * <p>
   * Exactly, as that comparison reads it ({@link #epochCountAsInstant}): a count of seconds past 2262-04-11 is the instant it
   * names, not the last one a count of nanoseconds holds (issue #15004).
   *
   * @return null when {@code value} is not a numeric string, when it has more digits than a long holds (the scan's comparison
   * refuses that pair, so it matches nothing), or when {@code dateTimeClass} is not one of those two classes: the scan compares
   * no such string with a {@link ZonedDateTime}, and {@code Type.convert} converts it to a {@link Date} or a {@link Calendar} itself
   */
  public static Object numericStringAsDateTime(final Database database, final Object value, final Class<?> dateTimeClass) {
    if (!(value instanceof String string) || string.isEmpty() || (dateTimeClass != LocalDateTime.class && dateTimeClass != Instant.class)
        || !FileUtils.isLong(string))
      return null;
    final long epochCount;
    try {
      epochCount = Long.parseLong(string);
    } catch (final NumberFormatException e) {
      return null;
    }
    final Instant instant = epochCountAsInstant(epochCount);
    return dateTimeClass == Instant.class ? instant : LocalDateTime.ofInstant(instant, UTC_ZONE_ID);
  }

  /**
   * The instant a bare epoch count names, at the precision its digit count tells ({@link #inferEpochPrecision}), exactly: every
   * count of every one of those units fits an {@link Instant}, so nothing saturates. What {@code BinaryComparator.compareTo} orders a
   * numeric string by against a point in time: converted to a count of nanoseconds, a count of seconds past 2262-04-11 saturated and
   * compared equal to every stored date-time past it (issue #15004).
   */
  public static Instant epochCountAsInstant(final long epochCount) {
    final long unitsPerSecond = switch (inferEpochPrecision(epochCount)) {
      case SECONDS -> 1L;
      case MILLIS -> 1_000L;
      case MICROS -> 1_000_000L;
      default -> 1_000_000_000L;
    };
    return Instant.ofEpochSecond(Math.floorDiv(epochCount, unitsPerSecond),
        Math.floorMod(epochCount, unitsPerSecond) * (1_000_000_000L / unitsPerSecond));
  }

  /**
   * Infers the epoch precision a bare numeric string most likely represents, from its digit count: for a
   * present-day moment, an epoch value grows by roughly 3 digits per finer precision step (~10 digits for
   * seconds, ~13 for millis, ~16 for micros, ~19 for nanos).
   * <p>
   * This cannot distinguish a genuinely small value from the coarser unit it also matches digit-for-digit at each
   * boundary - e.g. a millis timestamp within the first ~3 months of 1970, or a micros/nanos timestamp within the
   * first ~10 seconds of 1970 - the coarser unit wins every such tie, since a near-zero epoch value is far more
   * common as a duration/offset than as an actual date that close to the epoch.
   */
  private static ChronoUnit inferEpochPrecision(final long epochValue) {
    final int digits = digitCount(epochValue);
    if (digits <= 10)
      return ChronoUnit.SECONDS;
    else if (digits <= 13)
      return ChronoUnit.MILLIS;
    else if (digits <= 16)
      return ChronoUnit.MICROS;
    return ChronoUnit.NANOS;
  }

  /**
   * Counts the decimal digits of a non-negative value without the {@code String} allocation a
   * {@code Long.toString(value).length()} round trip would cost - {@link #inferEpochPrecision(long)} runs on the
   * {@code BinaryComparator} hot path for every date/numeric-string comparison. {@code value} is always
   * non-negative here: its only caller receives it from {@code Long.parseLong()} on a string that already passed
   * {@code FileUtils.isLong()}, which accepts only the digits {@code 0-9} (no sign).
   */
  private static int digitCount(long value) {
    int digits = 1;
    while (value >= 10) {
      value /= 10;
      digits++;
    }
    return digits;
  }

  /**
   * The single string-to-{@link LocalDateTime} entry point for the whole engine. {@code Type.convert} used to carry
   * its own copy of this chain and the two drifted (issue #4142 added this one so the GraphBatch bulk path, which
   * bypasses {@code Type.convert}, would accept the same inputs); both now call here, so a format accepted by one
   * write path is accepted by every write path. Tries, in order:
   * <ol>
   *   <li>{@link LocalDateTime#parse(CharSequence)} (ISO without zone);</li>
   *   <li>{@link ZonedDateTime#parse(CharSequence)} for ISO inputs ending in {@code Z} or
   *   with a {@code ±HH:mm} offset - the instant is converted to UTC before stripping the offset (see below);</li>
   *   <li>the schema's {@code dateTimeFormat};</li>
   *   <li>the schema's {@code dateFormat};</li>
   *   <li>{@link #SPACE_SEPARATED_DATE_TIME}, the SQL-timestamp spelling with an optional fraction and offset
   *   (issue #8090). Last so that it can only widen what is accepted, never reinterpret a string one of the
   *   schema's own patterns already claimed.</li>
   * </ol>
   * When {@code database} is {@code null} the schema patterns are skipped - there is no schema to read them from -
   * but the ISO and SQL-timestamp formats are still tried.
   * <p>
   * <b>One rule for an offset-bearing input, on every write path (issues #10489, #10498):</b> the instant it names is
   * stored as the UTC wall clock, the way a {@code LocalDateTime} is stored from a {@link java.util.Date}, a number, an
   * {@link java.time.Instant}, a {@link ZonedDateTime} or an {@link OffsetDateTime}: the string
   * {@code 2020-01-02T03:04:05+02:00} gives {@code 2020-01-02T01:04:05}, so a client writing over HTTP or SQL, one writing
   * over Bolt or Java, and the bulk load ({@code GraphBatch}) store one value for one instant. An input without an offset
   * has no instant to convert and keeps its wall clock, and so does one in UTC: the {@code Z} Cypher's
   * {@code datetime('2026-01-01T00:00:00')} renders itself with reads back as the wall clock the query named (issue
   * #4125). The database's zone plays no part in it: it is how a value is formatted for a reader, not where an instant is
   * stored, and rebasing onto it (what the bulk path did before #10498) stored a value no other path stores for that
   * instant, off by the zone's offset, for every database whose zone is not UTC.
   * <p>
   * A step whose format provably cannot match the input is not attempted at all - the order is unchanged, only the
   * wasted work is gone.
   *
   * @throws DateTimeParseException when no format matches. Never answers {@code null}: a datetime that cannot be
   *                                parsed has to fail the write rather than empty the column.
   */
  public static LocalDateTime parseDateTime(final Database database, final String string) {
    return parseDateTime(database, string, OffsetPolicy.CONVERT_TO_UTC);
  }

  /**
   * {@link #parseDateTime} with the offset of an offset-bearing input DROPPED rather than converted: the wall-clock
   * written is the wall-clock read. For the callers whose target has no zone to keep, a {@code LocalDate}: the day
   * written is the day meant.
   * <p>
   * A {@code DATETIME} does not read its strings this way: {@link #parseDateTime} stores the instant the text names, as
   * an {@code OffsetDateTime} value is stored (issues #10489, #10498). Issue #8090 unified WHICH FORMATS the chain
   * accepts, which is what was losing data.
   */
  public static LocalDateTime parseDateTimeKeepingWallClock(final Database database, final String string) {
    return parseDateTime(database, string, OffsetPolicy.KEEP_WALL_CLOCK);
  }

  /** What becomes of the offset of an offset-bearing input once it is parsed into a zone-less {@link LocalDateTime}. */
  private enum OffsetPolicy {
    /** Drop the offset: the wall clock written is the wall clock read. */
    KEEP_WALL_CLOCK,
    /** Convert the instant to UTC, the way a typed {@code OffsetDateTime} / {@code ZonedDateTime} is stored. */
    CONVERT_TO_UTC
  }

  private static LocalDateTime parseDateTime(final Database database, final String string, final OffsetPolicy offsetPolicy) {
    // The order below is the contract; what varies is only whether a step is ATTEMPTED, and a step is skipped only
    // when it provably cannot match. This matters because the chain is now on the hot path: before issue #8090 the
    // literal it exists for never parsed at all, so no client could have been writing at volume through here, and
    // every failed attempt costs a JDK exception with its stack trace. The target literal now reaches its formatter
    // without a single throw.
    final boolean spaceSeparated = hasSpaceDateTimeSeparator(string);

    DateTimeParseException isoFailure = null;
    if (!spaceSeparated) {
      // ISO demands a 'T'. With a space at the separator both of these are guaranteed to fail, so they are not run.
      try {
        return LocalDateTime.parse(string);
      } catch (final DateTimeParseException e) {
        try {
          return dropZone(ZonedDateTime.parse(string), offsetPolicy);
        } catch (final DateTimeParseException e2) {
          isoFailure = e2;
        }
      }
    }

    final Temporal parsed = parseSchemaOrSqlTimestamp(database, string, isoFailure);
    return parsed instanceof OffsetDateTime offset ?
        dropZone(offset.toZonedDateTime(), offsetPolicy) :
        (LocalDateTime) parsed;
  }

  /**
   * The tail of the chain both entry points share: the schema's patterns, then {@link #SPACE_SEPARATED_DATE_TIME}.
   * Answers an {@link OffsetDateTime} when whichever format matched captured an offset and a {@link LocalDateTime}
   * otherwise, leaving each caller to apply its own offset policy.
   * <p>
   * Shared rather than reached by {@code parseZonedDateTime} calling {@code parseDateTime}, which made it parse the
   * same string twice: once itself to look for an offset, then again inside the nested call that re-derived the
   * schema attempt and re-ran the same formatter. Bounded duplicate work, but on a path every {@code DATE} and
   * {@code Instant} string write in the SQL-timestamp form now reaches.
   *
   * @param isoFailure the ISO failure to report in preference to this step's own, or {@code null} when the ISO
   *                   formats were skipped because the input could not have matched them
   */
  private static Temporal parseSchemaOrSqlTimestamp(final Database database, final String string,
      final DateTimeParseException isoFailure) {
    if (database != null) {
      // getFormatter(), not DateTimeFormatter.ofPattern(): the latter binds the JVM default locale, so a schema
      // pattern with a textual field parsed here but not through format()/parse() (issue #7144)
      final Temporal fromSchema = parseWithSchemaPatterns(database, string);
      if (fromSchema != null)
        return fromSchema;
    }

    // Unconditional, not gated on the separator: the time part is optional, so this is also what reads a bare date.
    try {
      return (Temporal) SPACE_SEPARATED_DATE_TIME.parseBest(string, OffsetDateTime::from, LocalDateTime::from);
    } catch (final DateTimeParseException e) {
      throw isoFailure != null ? isoFailure : e;
    }
  }

  /**
   * True when the value is space-separated rather than ISO {@code 'T'}-separated, which is what lets
   * {@link #parseDateTime} skip the steps that cannot match: no ISO format admits a space anywhere, and
   * {@link #SPACE_SEPARATED_DATE_TIME} requires one.
   * <p>
   * The test is "contains a space at all" rather than "the character at index 10", because the latter assumes the
   * date part is exactly {@code yyyy-MM-dd} and mis-reads ISO's extended year forms, where the separator does not
   * sit at 10. Mis-reading only ever cost a guaranteed-to-fail attempt rather than a wrong answer, but this costs
   * no more and cannot be wrong.
   */
  private static boolean hasSpaceDateTimeSeparator(final String string) {
    return string.indexOf(' ') >= 0;
  }

  /**
   * Applies a schema pattern, answering {@code null} instead of throwing when it does not match.
   * <p>
   * {@code parseUnresolved} is the only entry point in {@link DateTimeFormatter} that reports a non-match by
   * returning {@code null} rather than by constructing a {@link DateTimeParseException}, so it is used as a
   * predicate: it says whether the pattern consumed the WHOLE string, and only then is the real parse run to get
   * the resolved value. Resolution can still fail on a structurally-matching string (a pattern admitting month 13,
   * say), which is why the real parse keeps its own guard.
   * <p>
   * The string is walked twice on a match - {@code parseUnresolved} to ask whether the pattern claimed all of it,
   * then the real parse for the value - because {@code parseUnresolved} deliberately stops before RESOLUTION: it
   * applies no {@code parseDefaulting}, runs no chronology, and would leave this method reimplementing what the
   * formatter already does. The second pass is the cost of not doing that, and it is paid only where the pattern
   * matched; a non-match, which is the common case for the formats that do not apply, still costs one pass and
   * no exception.
   * <p>
   * Answers an {@link OffsetDateTime} when the PATTERN captured an offset ({@code XXX} and friends) and a
   * {@link LocalDateTime} otherwise, so the offset a schema pattern read out of the value survives to the caller
   * and each policy can decide what to do with it. Resolving with {@code LocalDateTime.parse} here instead would
   * discard it before anyone could: a caller wanting the instant would then anchor a wall-clock that had already
   * lost its offset, and land on a different moment than the value named.
   */
  private static Temporal parseWithPattern(final String string, final String pattern) {
    final Temporal exact = parseWholeString(string, getFormatter(pattern));
    if (exact != null)
      return exact;

    // Issue #15444: the text may carry the fraction the JSON renderer adds to this very pattern. Tried second, so a text that
    // matches the pattern as written costs nothing more, and only where the pattern has a place for a fraction
    return parseWithFractionTolerantPattern(string, pattern);
  }

  /**
   * Reads {@code text} with a schema date-time pattern that also accepts the fractional second the JSON serializer adds to it, or
   * {@code null} when the text does not match it or the pattern has no place for a fraction (see
   * {@link #getFractionTolerantFormatter}). For the readers that try the pattern as written with a parser of their own first
   * ({@code Type.parseDate}, through {@code SimpleDateFormat}).
   * <p>
   * Answers an {@link OffsetDateTime} when the pattern captured an offset and a {@link LocalDateTime} otherwise, as
   * {@link #parseWithPattern} does.
   */
  public static Temporal parseWithFractionTolerantPattern(final String text, final String pattern) {
    final Optional<DateTimeFormatter> fractionTolerant = findFractionTolerantFormatter(pattern);
    return fractionTolerant.isPresent() ? parseWholeString(text, fractionTolerant.get()) : null;
  }

  private static Temporal parseWholeString(final String string, final DateTimeFormatter formatter) {
    final ParsePosition position = new ParsePosition(0);
    if (formatter.parseUnresolved(string, position) == null || position.getIndex() != string.length())
      return null;

    try {
      return (Temporal) formatter.parseBest(string, OffsetDateTime::from, LocalDateTime::from);
    } catch (final DateTimeParseException ignore) {
      return null;
    }
  }

  /**
   * The schema's two patterns, in order, as a {@link Temporal} that still carries any offset they captured.
   */
  private static Temporal parseWithSchemaPatterns(final Database database, final String string) {
    final String dateTimeFormat = database.getSchema().getDateTimeFormat();
    final String dateFormat = database.getSchema().getDateFormat();

    // Nothing to try when neither has been changed: SPACE_SEPARATED_DATE_TIME already accepts everything the two
    // built-in patterns do - a bare date, and a date with a space and a time - and resolves it identically, the same
    // defaulted hour/minute/second included. Walking them first would cost the commonest write on the commonest
    // configuration TWO extra formatter passes to reach the answer the shared shape gives anyway.
    if (DEFAULT_DATE_TIME_FORMAT.equals(dateTimeFormat) && DEFAULT_DATE_FORMAT.equals(dateFormat))
      return null;

    final Temporal fromDateTimeFormat = parseWithPattern(string, dateTimeFormat);
    return fromDateTimeFormat != null ? fromDateTimeFormat : parseWithPattern(string, dateFormat);
  }

  /**
   * Parses into a {@link ZonedDateTime}, PRESERVING an offset the input carries instead of dropping it.
   * <p>
   * The offset-dropping policy {@link #parseDateTimeKeepingWallClock} implements exists for a {@code LocalDateTime}
   * target, where there is no zone to keep and Cypher's {@code datetime()} round-trip depends on the wall-clock
   * surviving (issue #4125). For a {@code ZonedDateTime} target the zone IS the type, so discarding a real offset
   * would change the instant the client sent. It also made the answer depend on the SEPARATOR:
   * {@code '...T13:45:10+01:00'} kept its offset because {@link ZonedDateTime#parse} claimed it first, while the same
   * moment written {@code '... 13:45:10+01:00'} fell through to the wall-clock chain and lost it. Both spellings now
   * denote the same instant.
   * <p>
   * An input with no offset has nothing to preserve and is anchored to the database's zone, as before.
   */
  public static ZonedDateTime parseZonedDateTime(final Database database, final String string) {
    return parseZonedDateTime(database, string, true);
  }

  /**
   * As {@link #parseZonedDateTime(Database, String)}, but a caller that has ALREADY tried the schema's patterns with
   * its own parser passes {@code false} for {@code trySchemaPatterns}.
   * <p>
   * {@code Type.convertToDate} is that caller: a {@code java.util.Date} target reads the schema's patterns through
   * {@code SimpleDateFormat}, deliberately, for its lenient resolution and default-time-zone anchoring that
   * {@code java.time} does not reproduce. Walking them again here is not just repeated work on the commonest
   * DATETIME target - it is a SECOND interpretation of the same pattern, which could answer differently from the one
   * that target is defined by. Only the built-in shapes below are its business.
   * <p>
   * The database is still needed for the zone an offset-less value is attached to, which is why it is not simply
   * passed as {@code null}.
   */
  public static ZonedDateTime parseZonedDateTime(final Database database, final String string,
      final boolean trySchemaPatterns) {
    return parseZonedDateTime(database, string, trySchemaPatterns, null);
  }

  /**
   * As {@link #parseZonedDateTime(Database, String, boolean)}, with the zone an offset-less value is attached to given by the
   * caller (issue #16381): a DATE counts its day on the UTC clock, whatever the zone of the database.
   *
   * @param zoneOfZoneLessText the zone, or null for the database's
   */
  public static ZonedDateTime parseZonedDateTime(final Database database, final String string, final boolean trySchemaPatterns,
      final ZoneId zoneOfZoneLessText) {
    DateTimeParseException isoFailure = null;
    if (!hasSpaceDateTimeSeparator(string)) {
      // ISO demands a 'T', so both of these are guaranteed to fail on a space-separated value and are not run.
      //
      // Offset-LESS first, though this method exists to keep offsets: that is the commoner ISO shape, and whichever
      // is tried second pays a thrown exception on every value of the other kind. An offset-bearing value still
      // reaches ZonedDateTime.parse with its offset intact, one attempt later.
      try {
        // the zone is asked for only once the text is known to name none: a remote schema has no zone to answer
        return LocalDateTime.parse(string).atZone(zoneOfZoneLessText != null ? zoneOfZoneLessText : zoneOf(database));
      } catch (final DateTimeParseException e) {
        isoFailure = e;
      }
      try {
        return ZonedDateTime.parse(string);
      } catch (final DateTimeParseException ignore) {
        // Keep the offset-less failure: with no offset in the value, that is the format it most resembled.
      }
    }

    // A schema pattern can capture an offset too ('yyyy-MM-dd HH:mm:ss XXX'), and it is the value's own offset just
    // as much as an ISO one is, so it is kept rather than replaced by the database's zone.
    final Temporal parsed = parseSchemaOrSqlTimestamp(trySchemaPatterns ? database : null, string, isoFailure);
    return parsed instanceof OffsetDateTime offset ?
        offset.toZonedDateTime() :
        ((LocalDateTime) parsed).atZone(zoneOfZoneLessText != null ? zoneOfZoneLessText : zoneOf(database));
  }

  /**
   * The database's configured zone, falling back to the JVM's when there is no database in scope.
   */
  private static ZoneId zoneOf(final Database database) {
    if (database != null) {
      final ZoneId zoneId = database.getSchema().getZoneId();
      if (zoneId != null)
        return zoneId;
    }
    return ZoneId.systemDefault();
  }

  /**
   * Turns an offset-bearing value into the local datetime that gets stored, as the {@link OffsetPolicy} says. Neither
   * policy consults the database's zone: an instant is stored as the UTC wall clock or as the wall clock written.
   */
  private static LocalDateTime dropZone(final ZonedDateTime parsed, final OffsetPolicy offsetPolicy) {
    return offsetPolicy == OffsetPolicy.CONVERT_TO_UTC ?
        parsed.withZoneSameInstant(ZoneOffset.UTC).toLocalDateTime() :
        parsed.toLocalDateTime();
  }

  public static ChronoUnit parsePrecision(final String precision) {
    return switch (precision.toLowerCase(Locale.ENGLISH)) {
      case "year", "years" -> ChronoUnit.YEARS;
      case "month", "months" -> ChronoUnit.MONTHS;
      case "week", "weeks" -> ChronoUnit.WEEKS;
      case "day", "days" -> ChronoUnit.DAYS;
      case "hour", "hours" -> ChronoUnit.HOURS;
      case "minute", "minutes" -> ChronoUnit.MINUTES;
      case "second", "seconds" -> ChronoUnit.SECONDS;
      case "millisecond", "milliseconds", "millis" -> ChronoUnit.MILLIS;
      case "microsecond", "microseconds", "micros" -> ChronoUnit.MICROS;
      case "nanosecond", "nanoseconds", "nanos" -> ChronoUnit.NANOS;
      // a unit nothing names is the caller's argument: VALIDATION on every protocol, not a server fault (issue #12020)
      default -> throw new InvalidArgumentException("Unsupported datetime precision '" + InvalidArgumentException.quote(precision) + "'");
    };
  }

  public static ChronoUnit getPrecision(final int nanos) {
    if (nanos % 1_000_000_000 == 0)
      return ChronoUnit.SECONDS;
    if (nanos % 1_000_000 == 0)
      return ChronoUnit.MILLIS;
    if (nanos % 1_000 == 0)
      return ChronoUnit.MICROS;
    else
      return ChronoUnit.NANOS;
  }

  /**
   * Widening conversions (e.g. SECONDS to NANOS) delegate to {@link TimeUnit#convert}, which saturates to
   * {@link Long#MAX_VALUE}/{@link Long#MIN_VALUE} on overflow instead of silently wrapping the way a raw
   * multiplication would - the same reasoning already applied to {@code LocalDate}'s conversion a few lines up
   * in {@link #dateTimeToTimestamp(Database, Object, ChronoUnit)} (issue #5625). This matters more directly since
   * {@link #dateTimeToTimestampInferringStringPrecision} started routing bare numeric strings through a widening
   * conversion here (issue #5956 review follow-up): a MICROS-bucketed 16-digit string above roughly
   * {@code Long.MAX_VALUE / 1000} widened to NANOS by {@code BinaryComparator.compareTo} used to wrap to a large
   * negative number and silently invert the comparison.
   */
  public static long convertTimestamp(final long timestamp, final ChronoUnit from, final ChronoUnit to) {
    if (from == to)
      return timestamp;
    final TimeUnit fromUnit = toTimeUnit(from);
    final TimeUnit toUnit = toTimeUnit(to);
    if (toUnit.compareTo(fromUnit) < 0)
      return toUnit.convert(timestamp, fromUnit);
    // Narrowing FLOORS, as every other narrowing of an instant here does (LocalDateTime, Instant, ZonedDateTime, a count of
    // epoch units): TimeUnit.convert() truncates TOWARD ZERO, which for an instant before the epoch with a fractional part is the
    // LATER unit - 1969-12-31T23:59:59.999 in seconds would be 1970-01-01T00:00:00, one second after the instant it names
    return Math.floorDiv(timestamp, fromUnit.convert(1, toUnit));
  }

  private static TimeUnit toTimeUnit(final ChronoUnit unit) {
    return switch (unit) {
      case SECONDS -> TimeUnit.SECONDS;
      case MILLIS -> TimeUnit.MILLISECONDS;
      case MICROS -> TimeUnit.MICROSECONDS;
      case NANOS -> TimeUnit.NANOSECONDS;
      default -> throw new IllegalArgumentException("Not supported conversion unit '" + unit + "'");
    };
  }

  public static byte getBestBinaryTypeForPrecision(final ChronoUnit precision) {
    return switch (precision) {
      case SECONDS -> BinaryTypes.TYPE_DATETIME_SECOND;
      case MILLIS -> BinaryTypes.TYPE_DATETIME;
      case MICROS -> BinaryTypes.TYPE_DATETIME_MICROS;
      case NANOS -> BinaryTypes.TYPE_DATETIME_NANOS;
      case null, default -> throw new IllegalArgumentException("Not supported precision '" + precision + "'");
    };
  }

  public static final ChronoUnit getPrecisionFromType(final Type type) {
    return switch (type) {
      case DATETIME_SECOND -> ChronoUnit.SECONDS;
      case DATETIME -> ChronoUnit.MILLIS;
      case DATETIME_MICROS -> ChronoUnit.MICROS;
      case DATETIME_NANOS -> ChronoUnit.NANOS;
      default -> throw new IllegalArgumentException("Illegal date type from type " + type);
    };
  }

  public static final ChronoUnit getPrecisionFromBinaryType(final byte type) {
    return switch (type) {
      case BinaryTypes.TYPE_DATETIME_SECOND -> ChronoUnit.SECONDS;
      case BinaryTypes.TYPE_DATETIME -> ChronoUnit.MILLIS;
      case BinaryTypes.TYPE_DATETIME_MICROS -> ChronoUnit.MICROS;
      case BinaryTypes.TYPE_DATETIME_NANOS -> ChronoUnit.NANOS;
      default -> throw new IllegalArgumentException("Illegal date type from binary type " + type);
    };
  }

  public static int getNanos(final Object obj) {
    return switch (obj) {
      case null -> throw new IllegalArgumentException("Object is null");
      case LocalDateTime time -> time.getNano();
      case ZonedDateTime time -> time.getNano();
      case OffsetDateTime time -> time.getNano();
      case Instant instant -> instant.getNano();
      default -> throw new IllegalArgumentException("Object of class '" + obj.getClass() + "' is not supported");
    };
  }

  /**
   * Returns the sub-second precision actually carried by a temporal value, or {@code null} when the object is not a
   * temporal ArcadeDB stores with a sub-second precision (a {@code LocalDate}, a number, a string, anything else).
   * {@code Date} and {@code Calendar} cannot hold anything finer than a millisecond, so they always report
   * {@link ChronoUnit#MILLIS}.
   *
   * @param obj value to inspect
   *
   * @return the value's precision, or {@code null} if it is not a sub-second-capable temporal
   */
  public static ChronoUnit getPrecisionFromValue(final Object obj) {
    if (obj instanceof Date || obj instanceof Calendar)
      return ChronoUnit.MILLIS;
    if (obj instanceof LocalDateTime || obj instanceof ZonedDateTime || obj instanceof OffsetDateTime
        || obj instanceof Instant)
      return getPrecision(getNanos(obj));
    return null;
  }

  public static boolean isDate(final Object obj) {
    if (obj == null)
      return false;
    return obj instanceof Date || obj instanceof Calendar || obj instanceof LocalDate || obj instanceof LocalDateTime
        || obj instanceof ZonedDateTime || obj instanceof OffsetDateTime || obj instanceof Instant;
  }

  /**
   * The instant a date/time value denotes, reading a zone-less value at UTC as the engine's DATETIME is anchored, or
   * {@code null} for a value that is not one (a number, a string).
   */
  public static Instant toInstant(final Object value) {
    return switch (value) {
      case Date date -> date.toInstant();
      case Calendar calendar -> calendar.toInstant();
      case LocalDateTime localDateTime -> localDateTime.toInstant(ZoneOffset.UTC);
      case LocalDate localDate -> localDate.atStartOfDay(ZoneOffset.UTC).toInstant();
      case ZonedDateTime zonedDateTime -> zonedDateTime.toInstant();
      case OffsetDateTime offsetDateTime -> offsetDateTime.toInstant();
      case Instant instant -> instant;
      case null, default -> null;
    };
  }

  /**
   * {@code left - right} of two date/time values, exactly. Subtracting their epoch counts at the finer precision of the
   * two overflowed a {@code long} for a gap past 292 years at nanosecond precision (issue #10206), although a
   * {@link Duration} holds any gap between two instants.
   *
   * @return null when either operand is not a date/time value, for the caller to fall back to its numeric arithmetic
   */
  public static Duration difference(final Object left, final Object right) {
    final Instant leftInstant = toInstant(left);
    if (leftInstant == null)
      return null;
    final Instant rightInstant = toInstant(right);
    return rightInstant == null ? null : Duration.between(rightInstant, leftInstant);
  }

  /**
   * The value a comparison operand takes against {@code other}: a {@link LocalDate} compared with a value that carries a
   * time of day is that day at midnight, as SQL compares a DATE with a TIMESTAMP. Any other pair answers {@code value}
   * unchanged.
   * <p>
   * The comparison operators convert their right operand to the class of the left one, which narrows a datetime on the
   * right to its day, so {@code d1 = t1} held for {@code d1 = 2021-02-03} and {@code t1 = 2021-02-03T12:00} while
   * {@code t1 = d1}, which widens, did not (issue #10206). Widening the date instead makes the two orders agree.
   */
  public static Object dateAsMidnightAgainst(final Object value, final Object other) {
    return value instanceof LocalDate date && !(other instanceof LocalDate) && isDate(other) ? date.atStartOfDay() : value;
  }

  /** A whole number above every {@code long}: what {@link #floorOrBeyondLong} answers for a value of 20 integer digits or more. */
  public static final BigDecimal ABOVE_EVERY_LONG = BigDecimal.TEN.pow(20);

  /** A whole number below every {@code long}, see {@link #ABOVE_EVERY_LONG}. */
  public static final BigDecimal BELOW_EVERY_LONG = ABOVE_EVERY_LONG.negate();

  /**
   * The greatest whole number not above {@code value}, or {@link #ABOVE_EVERY_LONG} / {@link #BELOW_EVERY_LONG} for a value beyond
   * every {@code long} (20 integer digits or more). {@link BigDecimal#setScale} is not asked for a value whose exponent is far from
   * zero: {@code 1E+999999999} would make it build a number of a billion digits, and {@code 1E-999999999} the power of ten that
   * divides it, which a bound or a parameter of a query, sent by a client, must not be able to ask the server for.
   */
  public static BigDecimal floorOrBeyondLong(final BigDecimal value) {
    final int integerDigits = value.precision() - value.scale();
    if (integerDigits > 19)
      return value.signum() > 0 ? ABOVE_EVERY_LONG : BELOW_EVERY_LONG;
    if (integerDigits <= 0)
      // below 1 in absolute value: 0 for zero and for a positive, -1 for a negative
      return value.signum() < 0 ? BigDecimal.ONE.negate() : BigDecimal.ZERO;
    return value.setScale(0, RoundingMode.FLOOR);
  }

  /** Answer of {@link #compareNumberAndTemporal} for a pair that is not a number against a datetime: the caller keeps its own rule. */
  public static final int NOT_NUMBER_AND_TEMPORAL = 2;

  /**
   * Orders a number against a datetime, whichever side each is on, with the number read as a count of epoch milliseconds (what SQL
   * writes into any datetime, whatever its precision) and compared EXACTLY. The comparison operators used to convert the operand on
   * the right to the class of the one on the left, which cannot hold a datetime in a number (a number on the left answered "not
   * equal" and "not below" for every datetime, so {@code 2000 <> ts} was true for the sample at 2000), reads a fractional number as
   * the millisecond it falls in ({@code ts = 2000.5} was true for the sample at 2000, {@code ts >= 2000.5} too) and has no
   * datetime for a number outside the range of a long ({@code ts <= 1e19} was false for every sample); issue #10560.
   * <p>
   * The datetime is a {@link LocalDateTime}, {@link ZonedDateTime}, {@link OffsetDateTime}, {@link Instant}, {@link Date} or
   * {@link Calendar}, the classes a DATETIME is materialised as. A DATE, a string and the Cypher temporals are left to the caller.
   * <p>
   * A NaN is above every datetime, as it is above every number everywhere else in the engine (the order of {@link Double#compare}).
   *
   * @return the sign of {@code left - right} (-1, 0 or 1), or {@link #NOT_NUMBER_AND_TEMPORAL} when the pair is not a number against
   * a datetime
   */
  public static int compareNumberAndTemporal(final Object left, final Object right) {
    // A duration (what subtracting two datetimes answers) against a number reads the number as SECONDS, the unit HTTP shows the
    // duration in: WHERE sysdate() - ts < 3600 is "in the last hour". It used to be greater than every number (issue #12295)
    if (left instanceof Duration duration && right instanceof Number number)
      return DurationArithmetic.compareToSeconds(duration, number);
    if (right instanceof Duration duration && left instanceof Number number)
      return -DurationArithmetic.compareToSeconds(duration, number);
    if (left instanceof Number number)
      return compareNumberToDateTime(number, right);
    if (right instanceof Number number) {
      final int order = compareNumberToDateTime(number, left);
      return order == NOT_NUMBER_AND_TEMPORAL ? order : -order;
    }
    return NOT_NUMBER_AND_TEMPORAL;
  }

  /**
   * The nanoseconds a datetime holds below its millisecond: what a conversion to epoch milliseconds drops. 0 for the classes that hold
   * milliseconds only, and for anything that is not a datetime. Reads the same classes as {@link #compareNumberToDateTime}, which the
   * two have to keep in step ({@code DateUtilsCompareNumberAndTemporalTest} compares them class by class).
   */
  public static int subMillisecondNanos(final Object value) {
    final int nanos;
    if (value instanceof LocalDateTime localDateTime)
      nanos = localDateTime.getNano();
    else if (value instanceof ZonedDateTime zonedDateTime)
      nanos = zonedDateTime.getNano();
    else if (value instanceof OffsetDateTime offsetDateTime)
      nanos = offsetDateTime.getNano();
    else if (value instanceof Instant instant)
      nanos = instant.getNano();
    else
      return 0;
    return nanos % 1_000_000;
  }

  /**
   * The number {@link #compareNumberAndTemporal} compares a datetime with, exactly: its count of epoch milliseconds, a {@link Long}
   * for a datetime on a whole millisecond and a {@link BigDecimal} carrying the fraction for one that holds nanoseconds below it. An
   * index lookup of a datetime against a numeric key reads the datetime as this number, so that it finds the keys the scan's
   * comparison matches (issue #14658).
   *
   * @return null for a value that is not one of the datetime classes {@link #compareNumberAndTemporal} reads, and for a datetime no
   * long of milliseconds reaches
   */
  public static Number epochMillisOf(final Object dateTime) {
    if (dateTime instanceof Date date)
      return date.getTime();
    if (dateTime instanceof Calendar calendar)
      return calendar.getTimeInMillis();

    final long epochSecond;
    final int nanos;
    if (dateTime instanceof LocalDateTime localDateTime) {
      epochSecond = localDateTime.toEpochSecond(ZoneOffset.UTC);
      nanos = localDateTime.getNano();
    } else if (dateTime instanceof ZonedDateTime zonedDateTime) {
      epochSecond = zonedDateTime.toEpochSecond();
      nanos = zonedDateTime.getNano();
    } else if (dateTime instanceof OffsetDateTime offsetDateTime) {
      epochSecond = offsetDateTime.toEpochSecond();
      nanos = offsetDateTime.getNano();
    } else if (dateTime instanceof Instant instant) {
      epochSecond = instant.getEpochSecond();
      nanos = instant.getNano();
    } else
      return null;

    final long millis;
    try {
      millis = secondsToUnit(epochSecond, nanos, 1_000L);
    } catch (final ArithmeticException e) {
      return null;
    }
    final int subMillisecondNanos = nanos % 1_000_000;
    return subMillisecondNanos == 0 ? millis : BigDecimal.valueOf(millis).add(BigDecimal.valueOf(subMillisecondNanos, 6));
  }

  /** The sign of {@code number - dateTime} in epoch milliseconds, see {@link #compareNumberAndTemporal}. */
  private static int compareNumberToDateTime(final Number number, final Object dateTime) {
    final long millis;
    // the nanoseconds of the datetime below its millisecond: 0 for every class that holds milliseconds only
    final int subMillisecondNanos;
    if (dateTime instanceof Date date) {
      millis = date.getTime();
      subMillisecondNanos = 0;
    } else if (dateTime instanceof Calendar calendar) {
      millis = calendar.getTimeInMillis();
      subMillisecondNanos = 0;
    } else {
      final long epochSecond;
      final int nanos;
      if (dateTime instanceof LocalDateTime localDateTime) {
        epochSecond = localDateTime.toEpochSecond(ZoneOffset.UTC);
        nanos = localDateTime.getNano();
      } else if (dateTime instanceof ZonedDateTime zonedDateTime) {
        epochSecond = zonedDateTime.toEpochSecond();
        nanos = zonedDateTime.getNano();
      } else if (dateTime instanceof OffsetDateTime offsetDateTime) {
        epochSecond = offsetDateTime.toEpochSecond();
        nanos = offsetDateTime.getNano();
      } else if (dateTime instanceof Instant instant) {
        epochSecond = instant.getEpochSecond();
        nanos = instant.getNano();
      } else
        return NOT_NUMBER_AND_TEMPORAL;
      try {
        // the second above first when it is negative: the millisecond Long.MIN_VALUE lies in a second whose start a long cannot count
        millis = secondsToUnit(epochSecond, nanos, 1_000L);
      } catch (final ArithmeticException e) {
        // a year no long of milliseconds reaches: not a comparison this class answers
        return NOT_NUMBER_AND_TEMPORAL;
      }
      subMillisecondNanos = nanos % 1_000_000;
    }

    if (number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte
        || number instanceof AtomicLong || number instanceof AtomicInteger) {
      final int order = Long.compare(number.longValue(), millis);
      // the number is the millisecond the datetime starts in: the fraction left over makes the datetime the later one
      return order != 0 ? order : subMillisecondNanos > 0 ? -1 : 0;
    }

    final BigDecimal exact;
    if (number instanceof BigDecimal bigDecimal)
      exact = bigDecimal;
    else if (number instanceof BigInteger bigInteger) {
      if (bigInteger.bitLength() > 63)
        // far outside the milliseconds of any datetime a long can hold
        return bigInteger.signum();
      exact = new BigDecimal(bigInteger);
    } else {
      final double value = number instanceof Float f ? Type.widenFloat(f) : number.doubleValue();
      if (Double.isNaN(value))
        return 1;
      if (Double.isInfinite(value))
        return value > 0 ? 1 : -1;
      if (Math.abs(value) < 9.0e18) {
        // The common case, a double that is a whole number of milliseconds (1.7E12) or a fraction of one, decided on longs with no
        // BigDecimal: the number is floor + fraction and the datetime is millis + fraction, both fractions in [0, 1)
        final double floor = Math.floor(value);
        final int order = Long.compare((long) floor, millis);
        if (order != 0)
          return order;
        final boolean wholeNumber = floor == value;
        if (wholeNumber)
          return subMillisecondNanos > 0 ? -1 : 0;
        if (subMillisecondNanos == 0)
          return 1;
      }
      // The decimal the double is compared as everywhere else (Type.floatingToBigDecimal), its shortest spelling below 2^53, and of an index key against its bound (FloatingKeyBound.isLossy). With the
      // expansion a DOUBLE holding 100.0005 was above the datetime at 100.0005 ms, while an index on it found the key (issue #14658)
      exact = Type.floatingToBigDecimal(value);
    }

    final BigDecimal dateTimeMillis = BigDecimal.valueOf(millis).add(BigDecimal.valueOf(subMillisecondNanos, 6));
    return Integer.signum(exact.compareTo(dateTimeMillis));
  }

  public static ChronoUnit getHigherPrecision(final Object... objs) {
    if (objs == null || objs.length == 0)
      return null;

    ChronoUnit highestPrecision = ChronoUnit.MILLIS;
    for (int i = 0; i < objs.length; i++) {
      final ChronoUnit precision = getPrecisionFromValue(objs[i]);
      if (precision == null)
        continue;

      if (precision.compareTo(highestPrecision) < 0)
        highestPrecision = precision;
    }
    return highestPrecision;
  }

  public static LocalDateTime millisToLocalDateTime(final long millis, final String timeZone) {
    if (timeZone == null)
      return Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault()).toLocalDateTime();
    return Instant.ofEpochMilli(millis).atZone(ZoneId.of(timeZone)).toLocalDateTime();
  }

  public static LocalDate millisToLocalDate(final long millis) {
    // THE INVERSE OF HOW JSONObject WRITES A DATE: UTC MIDNIGHT, INDEPENDENT OF THE JVM TIME ZONE
    return LocalDate.ofInstant(Instant.ofEpochMilli(millis), ZoneOffset.UTC);
  }

  public static String format(final Object obj, final String format) {
    return format(obj, format, null);
  }

  public static String format(final Object obj, final String format, final String timeZone) {
    if (obj instanceof Number number)
      return getFormatter(format).format(millisToLocalDateTime(numberToEpochUnits(number), timeZone));
    else if (obj instanceof Date date)
      return getFormatter(format).format(millisToLocalDateTime(date.getTime(), timeZone));
    else if (obj instanceof Calendar calendar)
      return getFormatter(format).format(millisToLocalDateTime(calendar.getTimeInMillis(), timeZone));
    else if (obj instanceof LocalDateTime time) {
      // A DATETIME is held as the UTC wall clock, so it denotes an instant: convert it into the requested zone rather than
      // attaching the zone to the same wall clock, which rendered UTC fields as if they were local ones (issue #10676)
      if (timeZone != null)
        return time.atZone(UTC_ZONE_ID).withZoneSameInstant(ZoneId.of(timeZone)).format(getFormatter(format));
      else
        return getFormatter(format).format(time);
    } else if (obj instanceof ZonedDateTime time)
      // the requested zone used to be ignored here, through the generic TemporalAccessor branch (issue #10676)
      return getFormatter(format).format(timeZone != null ? time.withZoneSameInstant(ZoneId.of(timeZone)) : time);
    else if (obj instanceof OffsetDateTime time)
      return getFormatter(format).format(timeZone != null ? time.atZoneSameInstant(ZoneId.of(timeZone)) : time);
    else if (obj instanceof Instant instant)
      // An Instant carries no date/time fields on its own, so a pattern like `yyyy-MM-dd HH:mm:ss`
      // throws UnsupportedTemporalTypeException unless it is first anchored to a zone. UTC is the
      // anchor used everywhere else in this class (see dateTime() and dateTimeToTimestamp()), so
      // `arcadedb.dateTimeImplementation=java.time.Instant` renders exactly like LocalDateTime.
      return getFormatter(format).format(LocalDateTime.ofInstant(instant, timeZone != null ? ZoneId.of(timeZone) : UTC_ZONE_ID));
    else if (obj instanceof LocalDate date)
      // A DATE is the day at midnight, as the java.util.Date implementation of the same type always rendered it, so a
      // time field formats as 00 instead of throwing UnsupportedTemporalTypeException (issue #10206). A day is not an instant, so
      // the requested zone is attached to its midnight, not converted into: a zone west of UTC must not move it to the day
      // before (issue #10676)
      return getFormatter(format).format(timeZone != null ? date.atStartOfDay(ZoneId.of(timeZone)) : date.atStartOfDay());
    else if (obj instanceof TemporalAccessor accessor)
      return getFormatter(format).format(accessor);
    return null;
  }

  /**
   * Reads a text with the pattern the CALLER named, under the one rule of {@link #parseDateTime(Database, String)}: when the text
   * names an instant - the pattern read an offset ({@code XXX}, {@code Z}, {@code O}) or a zone ({@code VV}, {@code z}) out of it -
   * the instant is stored as the UTC wall clock, whatever the pattern is and whoever named it (issue #10596). Reading the text with
   * {@code LocalDateTime.parse(text, formatter)} takes the LOCAL fields of the parse and discards the offset the pattern just read,
   * which stored the same instant as 03:04:05 from {@code asDateTime('...XXX')} and as 01:04:05 from the schema's own pattern.
   * <p>
   * A text that names no zone has no instant to convert: it keeps its wall clock, as one without a pattern does, unless the caller
   * says where it was written ({@code zoneOfZoneLessText}): {@code date(value, format, timezone)} reads it there, and the instant
   * is stored as the UTC wall clock of that.
   *
   * @param zoneOfZoneLessText where a text that names no zone was written, or {@code null} for the wall clock as it is
   *
   * @throws DateTimeParseException when the text does not match the pattern, or does not hold a date
   */
  public static LocalDateTime parseDateTimeWithFormat(final String text, final String format, final ZoneId zoneOfZoneLessText) {
    return parseDateTimeWithFormat(text, getFormatter(format), zoneOfZoneLessText);
  }

  /** As {@link #parseDateTimeWithFormat(String, String, ZoneId)} for a formatter the caller already holds. */
  public static LocalDateTime parseDateTimeWithFormat(final String text, final DateTimeFormatter formatter,
      final ZoneId zoneOfZoneLessText) {
    return formatter.parse(text, parsed -> {
      if (parsed.query(TemporalQueries.zone()) != null)
        return dropZone(ZonedDateTime.from(parsed), OffsetPolicy.CONVERT_TO_UTC);

      final LocalDateTime local = LocalDateTime.from(parsed);
      return zoneOfZoneLessText != null ? dropZone(local.atZone(zoneOfZoneLessText), OffsetPolicy.CONVERT_TO_UTC) : local;
    });
  }

  /**
   * {@link #parseDateTimeWithFormat} with the offset of an offset-bearing text DROPPED rather than converted, for the callers whose
   * target has no zone to keep, a {@code LocalDate}: the day written is the day meant. See {@link #parseDateTimeKeepingWallClock}.
   */
  public static LocalDateTime parseDateTimeKeepingWallClockWithFormat(final String text, final String format) {
    return getFormatter(format).parse(text, LocalDateTime::from);
  }

  /**
   * Reads a text with a pattern into a {@link ZonedDateTime} that keeps the zone or offset the text names, and is anchored to
   * {@code zoneOfZoneLessText} when it names none. For the callers that answer an epoch or the fields of a moment rather than a
   * stored {@code DATETIME}: they need the instant, which {@code LocalDateTime.parse(text, formatter)} lost with the offset
   * (issue #10596).
   *
   * @throws DateTimeParseException when the text does not match the pattern, or does not hold a date
   */
  public static ZonedDateTime parseZonedDateTimeWithFormat(final String text, final DateTimeFormatter formatter,
      final ZoneId zoneOfZoneLessText) {
    return formatter.parse(text, parsed -> parsed.query(TemporalQueries.zone()) != null ?
        ZonedDateTime.from(parsed) :
        LocalDateTime.from(parsed).atZone(zoneOfZoneLessText));
  }

  public static DateTimeFormatter getFormatter(final String format) {
    final DateTimeFormatter cached = CACHED_FORMATTERS.get(format);
    if (cached != null)
      return cached;

    final DateTimeFormatter formatter = buildFormatter(format, false);

    // Bounded rather than evicting: the working set is a handful of schema formats that all fit, so an LRU would only
    // add a lock on a hot path to reorder entries nothing ever evicts. A slight overshoot when several threads race
    // past the check is harmless - the map is capped by intent, not by contract.
    if (CACHED_FORMATTERS.size() < MAX_CACHED_FORMATTERS)
      CACHED_FORMATTERS.putIfAbsent(format, formatter);

    return formatter;
  }

  /**
   * The READ formatter of a schema date-time pattern: {@link #getFormatter} of the same pattern, except that it also accepts the
   * fractional second the JSON serializer renders into it (issue #15444, the reader of what #14883 writes). A value with a fraction
   * is rendered under a pattern that has no fraction field with {@code .SSS...} after the seconds, and under one whose fraction
   * field is narrower than the column with that field widened to 6 or 9 digits, text the pattern as written does not read. So:
   * <ul>
   *   <li>a pattern with a fraction field ({@code S}): its last run reads 1 to 9 digits, as a decimal fraction. Its own width is
   *   still the one rendered, the widened one is read back, and a shorter one means what it says ({@code .5} is half a
   *   second);</li>
   *   <li>a pattern with a seconds field and no sub-second field: an optional {@code .} and 1 to 9 digits after the seconds;</li>
   *   <li>anything else (no seconds field, or a sub-second field spelled {@code n} or {@code N}): the renderer adds nothing, and
   *   the answer is what {@link #getFormatter} answers.</li>
   * </ul>
   * Only for reading: {@code format()} keeps the pattern as written. The rest is {@link #buildFormatter}'s, the strict resolver,
   * the {@code y} read as {@code u}, the pinned locale and the defaults included.
   */
  public static DateTimeFormatter getFractionTolerantFormatter(final String format) {
    final Optional<DateTimeFormatter> fractionTolerant = findFractionTolerantFormatter(format);
    return fractionTolerant.isPresent() ? fractionTolerant.get() : getFormatter(format);
  }

  /**
   * The formatter of {@link #getFractionTolerantFormatter}, or empty when the pattern has no place for a fraction. Not told by comparing
   * it with the one of {@link #getFormatter}: past the ceiling of the caches each call builds its own instance.
   */
  private static Optional<DateTimeFormatter> findFractionTolerantFormatter(final String format) {
    final Optional<DateTimeFormatter> cached = CACHED_FRACTION_TOLERANT_FORMATTERS.get(format);
    if (cached != null)
      return cached;

    final Optional<DateTimeFormatter> formatter = Optional.ofNullable(buildFormatter(format, true));
    // bounded as CACHED_FORMATTERS is, for the same reason
    if (CACHED_FRACTION_TOLERANT_FORMATTERS.size() < MAX_CACHED_FORMATTERS)
      CACHED_FRACTION_TOLERANT_FORMATTERS.putIfAbsent(format, formatter);

    return formatter;
  }

  /**
   * Where the seconds and the sub-second fields of a date-time pattern are, outside quoted literals ({@code ''} toggles the quote
   * twice, so an escaped quote needs no case). The one scan both sides of a round trip agree on: the JSON serializer renders a
   * fraction where it says (issue #14883) and {@link #getFractionTolerantFormatter} reads it there (issue #15444).
   *
   * @param secondsEnd    the index right after the last {@code s} field, or -1 when the pattern has none
   * @param fractionStart the index of the last run of {@code S} (fraction-of-second), or -1 when the pattern has none
   * @param fractionEnd   the index right after that run, or -1
   * @param nanoField     whether the pattern spells a sub-second field with {@code n} (nano-of-second) or {@code N} (nano-of-day)
   */
  public record SecondFields(int secondsEnd, int fractionStart, int fractionEnd, boolean nanoField) {
    public boolean hasFractionField() {
      return fractionEnd >= 0;
    }

    public int fractionLength() {
      return fractionEnd - fractionStart;
    }

    /**
     * Where a fraction the pattern does not spell goes: right after the seconds, when there are seconds to qualify and no other
     * sub-second field. -1 otherwise: with an {@code S} field the fraction is that field, and with {@code n} or {@code N} a fraction
     * after the seconds would be the sub-second part twice.
     */
    public int fractionInsertionPoint() {
      return fractionEnd < 0 && secondsEnd > 0 && !nanoField ? secondsEnd : -1;
    }
  }

  /** See {@link SecondFields}. */
  public static SecondFields scanSecondFields(final String pattern) {
    int fractionEnd = -1;
    int fractionLength = 0;
    int secondsEnd = -1;
    boolean nanoField = false;
    boolean quoted = false;
    for (int i = 0; i < pattern.length(); i++) {
      final char c = pattern.charAt(i);
      if (c == '\'')
        quoted = !quoted;
      else if (quoted)
        continue;
      else if (c == 'S') {
        fractionLength = i == fractionEnd ? fractionLength + 1 : 1;
        fractionEnd = i + 1;
      } else if (c == 's')
        secondsEnd = i + 1;
      else if (c == 'n' || c == 'N')
        nanoField = true;
    }
    return new SecondFields(secondsEnd, fractionEnd >= 0 ? fractionEnd - fractionLength : -1, fractionEnd, nanoField);
  }

  /**
   * Builds the formatter of a user or schema pattern.
   * <ul>
   *   <li>The locale is pinned, so a storage format renders and parses the same bytes on every server: a textual field
   *   (MMM, EEE) never follows the JVM default, which the cache would otherwise freeze at the first caller's
   *   (issue #7112).</li>
   *   <li>It resolves {@link ResolverStyle#STRICT STRICT}ly: the default SMART resolver moved an impossible date to
   *   a possible one ({@code 2021-02-30} read as {@code 2021-02-28}, {@code 24:00:00} as midnight of the next day), so
   *   a typo became a different, valid value instead of a refusal (issue #10206).</li>
   *   <li>{@code y} (year-of-era) is read as {@code u} (proleptic year) unless the pattern names the era ({@code G}).
   *   STRICT cannot resolve a year-of-era without an era, and year-of-era has no year 0, so {@code 'yyyy-MM-dd'}
   *   refused {@code 0000-01-01} that the ISO formats accept, and rendered year 0 as {@code 0001}, which read back
   *   as a different year. The two letters agree on every year of the common era.</li>
   *   <li>A missing hour defaults to midnight, as it always did, but only when the pattern has no hour field at all:
   *   the 12-hour fields ({@code h}, {@code K}) derive the hour of the day from the AM/PM marker, and an unconditional
   *   default of that same hour conflicted with it, so no pattern with {@code hh ... a} ever parsed. A 12-hour field
   *   without a marker reads as AM.</li>
   * </ul>
   *
   * @param fractionTolerant build the read formatter of {@link #getFractionTolerantFormatter} instead, or answer {@code null} when
   *                         the pattern has no place for a fraction
   */
  private static DateTimeFormatter buildFormatter(final String format, final boolean fractionTolerant) {
    boolean quoted = false;
    boolean era = false;
    boolean hourOfDay = false;
    boolean hourOfAmPm = false;
    for (int i = 0; i < format.length(); i++) {
      final char c = format.charAt(i);
      if (c == '\'')
        quoted = !quoted;
      else if (!quoted) {
        if (c == 'G')
          era = true;
        else if (c == 'H' || c == 'k')
          hourOfDay = true;
        else if (c == 'h' || c == 'K')
          hourOfAmPm = true;
      }
    }

    String pattern = format;
    if (!era && format.indexOf('y') >= 0) {
      final char[] chars = format.toCharArray();
      quoted = false;
      for (int i = 0; i < chars.length; i++) {
        if (chars[i] == '\'')
          quoted = !quoted;
        else if (!quoted && chars[i] == 'y')
          chars[i] = 'u';
      }
      pattern = new String(chars);
    }

    final DateTimeFormatterBuilder builder = new DateTimeFormatterBuilder();
    if (fractionTolerant) {
      // the mapping above replaces letters one for one, so the indices of the scan hold in the mapped pattern. Each split falls
      // outside a quoted literal; one inside an optional section ([...]) is fine, the builder keeps the section open across calls
      final SecondFields fields = scanSecondFields(pattern);
      if (fields.hasFractionField())
        builder.appendPattern(pattern.substring(0, fields.fractionStart()))//
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, false)//
            .appendPattern(pattern.substring(fields.fractionEnd()));
      else if (fields.fractionInsertionPoint() > 0)
        builder.appendPattern(pattern.substring(0, fields.fractionInsertionPoint()))//
            .optionalStart().appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true).optionalEnd()//
            .appendPattern(pattern.substring(fields.fractionInsertionPoint()));
      else
        return null;
    } else
      builder.appendPattern(pattern);

    if (!hourOfDay)
      builder.parseDefaulting(hourOfAmPm ? ChronoField.AMPM_OF_DAY : ChronoField.HOUR_OF_DAY, 0);
    return builder.parseDefaulting(ChronoField.MINUTE_OF_HOUR, 0).parseDefaulting(ChronoField.SECOND_OF_MINUTE, 0)
        .toFormatter(Locale.ENGLISH).withResolverStyle(ResolverStyle.STRICT);
  }

  /**
   * Number of patterns currently remembered by {@link #getFormatter(String)}. Test-only visibility into the bound
   * introduced by issue #6388.
   */
  public static int getCachedFormatterCount() {
    return CACHED_FORMATTERS.size();
  }

  /**
   * The UTC wall clock of an epoch-millis timestamp. floorDiv/floorMod keep the nanosecond part non-negative for a
   * pre-epoch value, which {@link LocalDateTime#ofEpochSecond} would otherwise reject.
   */
  public static LocalDateTime localDateTimeFromEpochMillis(final long millis) {
    return LocalDateTime.ofEpochSecond(Math.floorDiv(millis, 1_000L), (int) (Math.floorMod(millis, 1_000L) * 1_000_000L), ZoneOffset.UTC);
  }

  public static Object getDate(final Object date, final Class dateImplementation) {
    if (date == null)
      return null;

    if (date.getClass().equals(dateImplementation))
      return date;

    // the same instant, nanoseconds included, in the zone dateTime() reads a stored DATETIME into: these classes had no arm, so
    // a number came back as the number and a LocalDateTime as a LocalDateTime (issue #14649)
    if (dateImplementation.equals(Instant.class) || dateImplementation.equals(ZonedDateTime.class)) {
      final Instant dateInstant = toInstant(date);
      final Instant instant = dateInstant != null ? dateInstant : Instant.ofEpochMilli(dateTimeToTimestampExact(null, date, ChronoUnit.MILLIS));
      return dateImplementation.equals(Instant.class) ? instant : ZonedDateTime.ofInstant(instant, UTC_ZONE_ID);
    }

    // dateTimeToTimestamp() saturates a DATE past the millisecond range, which orders it right in a comparison but is another
    // instant as a converted value (issue #11625): a date-time takes the date's midnight exactly, and a Date or a Calendar,
    // which hold milliseconds, refuse it as they did before
    if (date instanceof LocalDate localDate) {
      if (dateImplementation.equals(LocalDateTime.class))
        return localDate.atStartOfDay();
      if (dateImplementation.equals(Date.class) || dateImplementation.equals(Calendar.class))
        Math.multiplyExact(localDate.toEpochDay(), DateUtils.MS_IN_A_DAY);
    }

    // The exact conversion, not the saturating one a comparison uses: an instant past the millisecond range saturated to
    // Long.MAX_VALUE/MIN_VALUE is a different instant, so it is refused here as the LocalDate above is (issue #13040)
    final long timestamp = DateUtils.dateTimeToTimestampExact(null, date, ChronoUnit.MILLIS);

    if (dateImplementation.equals(Date.class))
      return new Date(timestamp);
    else if (dateImplementation.equals(Calendar.class)) {
      final Calendar cal = Calendar.getInstance();
      cal.setTimeInMillis(timestamp);
      return cal;
    } else if (dateImplementation.equals(LocalDate.class))
      // floorDiv, not '/': the fourth site of the truncating division #7638 fixed elsewhere, and reachable under
      // the DEFAULT dateImplementation through asDate()/date()/sysdate(). 1969-12-31T12:00Z truncated to day 0
      // and came back as 1970-01-01 (found in review).
      return LocalDate.ofEpochDay(Math.floorDiv(timestamp, DateUtils.MS_IN_A_DAY));
    else if (dateImplementation.equals(LocalDateTime.class))
      // floorDiv AND floorMod, for a worse version of the same bug: Java's '%' keeps the DIVIDEND's sign, so a
      // pre-epoch timestamp with a sub-second component produced a NEGATIVE nanoOfSecond, which
      // LocalDateTime.ofEpochSecond validates and rejects - asDateTime() did not merely misreport such an
      // instant, it threw DateTimeException. floorMod pairs with floorDiv so second and nanosecond stay
      // consistent: the seconds floor down and the remainder is the non-negative distance above that second.
      return localDateTimeFromEpochMillis(timestamp);
    else
      return date;
  }

  public static String formatElapsed(final long ms) {
    if (ms < 1000)
      return ms + " ms";

    final long seconds = ms / 1000;
    if (seconds < 60)
      return seconds + " seconds";

    final float minutes = seconds / 60F;
    if (minutes < 60F)
      return "%.1f minutes".formatted(minutes);

    final float hours = minutes / 60F;
    if (hours < 24F)
      return "%.1f hours".formatted(hours);

    final float days = hours / 24F;
    if (days < 30F)
      return "%.1f days".formatted(days);

    final float months = days / 30F;
    if (months < 12F)
      return "%.1f months".formatted(months);

    return "%.1f years".formatted(months / 12F);
  }

  public static boolean areSameDay(final Date d1, final Date d2) {
    final Calendar c1 = Calendar.getInstance();
    c1.setTime(d1);
    final Calendar c2 = Calendar.getInstance();
    c2.setTime(d2);
    return c1.get(Calendar.YEAR) == c2.get(Calendar.YEAR) && c1.get(Calendar.DAY_OF_YEAR) == c2.get(Calendar.DAY_OF_YEAR);
  }
}
