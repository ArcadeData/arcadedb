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
package com.arcadedb.query.opencypher.temporal;

import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.schema.Type;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.arcadedb.query.opencypher.temporal.CypherDate.toDouble;

/**
 * OpenCypher Duration value. Combines calendar (months, days) and clock (seconds, nanoseconds) components.
 * Cypher durations are distinct from Java's Period and Duration — they track all four components.
 *
 * Components: months (includes years), days (includes weeks), seconds, nanosAdjustment.
 * Fractional values cascade: 1.5 years = 1 year + 6 months.
 */
public class CypherDuration implements CypherTemporalValue {
  // A component is a signed integer, with a fraction (dot or comma) allowed only on the last component the text carries
  // (checked after the match). Group 1 is the sign of the whole duration, group 6 the time part, 'T' included.
  private static final String  ISO_NUMBER  = "([-+]?\\d+(?:[.,]\\d+)?)";
  private static final Pattern ISO_PATTERN = Pattern.compile(
      "([-+]?)P(?:" + ISO_NUMBER + "Y)?(?:" + ISO_NUMBER + "M)?(?:" + ISO_NUMBER + "W)?(?:" + ISO_NUMBER + "D)?(T(?:" + ISO_NUMBER
          + "H)?(?:" + ISO_NUMBER + "M)?(?:" + ISO_NUMBER + "S)?)?");
  // The groups of ISO_PATTERN holding a component, most significant first
  private static final int[]   ISO_COMPONENT_GROUPS = { 2, 3, 4, 5, 7, 8, 9 };
  // Alternative date-based format: P<years>-<months>-<days>T<hours>:<minutes>:<seconds>[.fraction]
  private static final Pattern DATE_BASED_PATTERN = Pattern.compile(
      "P(\\d+)-(\\d+)-(\\d+)T(\\d+):(\\d+):(\\d+(?:\\.\\d+)?)");

  private static final long     MILLIS_PER_SECOND = 1_000L;
  private static final long     MICROS_PER_SECOND = 1_000_000L;
  private static final long     NANOS_PER_SECOND  = 1_000_000_000L;
  // The average Gregorian month, 365.2425 / 12 days: exactly 2,629,746 seconds
  private static final long       AVERAGE_SECONDS_PER_MONTH = 2_629_746L;
  private static final BigInteger SECONDS_PER_DAY           = BigInteger.valueOf(86_400L);
  private static final BigInteger NANOS_PER_SECOND_BIG      = BigInteger.valueOf(NANOS_PER_SECOND);
  private static final String[] WHOLE_UNIT_KEYS = { "years", "quarters", "months", "weeks", "days", "hours", "minutes", "seconds" };
  static final Set<String> DURATION_KEYS = Set.of("years", "quarters", "months", "weeks", "days", "hours", "minutes", "seconds",
      "milliseconds", "microseconds", "nanoseconds");

  private final long months;
  private final long days;
  private final long seconds;
  private final int nanosAdjustment; // 0..999_999_999

  /**
   * The nanosecond argument is a {@code long} and may hold any number of whole seconds, which are folded into
   * {@code seconds}: the {@code milliseconds}/{@code microseconds}/{@code nanoseconds} map fields are unbounded, so
   * {@code duration({nanoseconds: 3000000000})} is three seconds. It was an {@code int}, and every caller that carried
   * more than 2^31 ns wrapped silently, often to a negative duration (issue #8385).
   */
  public CypherDuration(final long months, final long days, final long seconds, final long nanosAdjustment) {
    this.months = months;
    this.days = days;
    try {
      this.seconds = Math.addExact(seconds, Math.floorDiv(nanosAdjustment, 1_000_000_000L));
    } catch (final ArithmeticException e) {
      // Reachable with client-supplied values (a Bolt duration struct): an overflow is the caller's mistake and must not
      // reach the wire layers as an unrecognised throwable (same as divide(), issue #5602)
      throw new ArithmeticErrorException("Duration overflow: " + seconds + " seconds + " + nanosAdjustment + " nanoseconds");
    }
    this.nanosAdjustment = (int) Math.floorMod(nanosAdjustment, 1_000_000_000L);
  }

  public static CypherDuration parse(final String str) {
    // Try alternative date-based format first: P<years>-<months>-<days>T<hours>:<minutes>:<seconds>
    final Matcher dm = DATE_BASED_PATTERN.matcher(str);
    if (dm.matches()) {
      final double years = Double.parseDouble(dm.group(1));
      final double months = Double.parseDouble(dm.group(2));
      final double daysVal = Double.parseDouble(dm.group(3));
      final double hours = Double.parseDouble(dm.group(4));
      final double minutes = Double.parseDouble(dm.group(5));
      final double secs = Double.parseDouble(dm.group(6));
      return fromComponents(years, months, 0, daysVal, hours, minutes, secs, 0, 0);
    }

    final Matcher m = ISO_PATTERN.matcher(str);
    if (!m.matches() || !isWellFormed(m))
      throw new IllegalArgumentException("Invalid duration string: " + str);

    final String[] c = new String[7];
    for (int i = 0; i < c.length; i++)
      c[i] = component(m, ISO_COMPONENT_GROUPS[i]);

    // Only the last component may carry a fraction (isWellFormed), and a fraction of seconds is read exactly by parseExact. A
    // fraction of any larger unit is split off its component: every whole count stays exact in long arithmetic, and only the
    // fraction below one unit cascades through a double into the smaller units
    int fractional = -1;
    for (int i = 0; i < 6; i++)
      if (!isIntegral(c[i]))
        fractional = i;

    final CypherDuration parsed;
    if (fractional < 0)
      parsed = parseExact(m, c);
    else {
      final String text = c[fractional];
      final int dot = text.indexOf('.');
      final double[] fraction = new double[6];
      fraction[fractional] = Double.parseDouble((text.charAt(0) == '-' ? "-0" : "0") + text.substring(dot));
      c[fractional] = text.substring(0, dot);
      parsed = parseExact(m, c).add(
          fromComponents(fraction[0], fraction[1], fraction[2], fraction[3], fraction[4], fraction[5], 0, 0, 0));
    }

    return "-".equals(m.group(1)) ? parsed.negate() : parsed;
  }

  /**
   * What the pattern alone cannot say, as Neo4j reads it (issue #10055): the text carries at least one component (no bare
   * {@code P}), a {@code T} is followed by at least one time component (no {@code PT}, no {@code P1YT}), and only the last
   * component carries a fraction ({@code P1.5Y2M} is refused: the fraction would cascade into a component written after it).
   */
  private static boolean isWellFormed(final Matcher m) {
    int last = -1;
    for (int i = 0; i < ISO_COMPONENT_GROUPS.length; i++)
      if (m.group(ISO_COMPONENT_GROUPS[i]) != null) {
        if (last >= 0 && !isIntegral(m.group(ISO_COMPONENT_GROUPS[last])))
          return false;
        last = i;
      }
    if (last < 0)
      return false;
    return m.group(6) == null || m.group(7) != null || m.group(8) != null || m.group(9) != null;
  }

  /** The component text with a decimal comma read as a dot, as ISO 8601 allows; {@code null} when the text has none. */
  private static String component(final Matcher m, final int group) {
    final String text = m.group(group);
    return text != null && text.indexOf(',') >= 0 ? text.replace(',', '.') : text;
  }

  private static boolean isIntegral(final String component) {
    return component == null || (component.indexOf('.') < 0 && component.indexOf(',') < 0);
  }

  /**
   * Parses an ISO text whose whole-unit components carry no fraction (the shape {@link #toString()} always writes) in
   * exact {@code long} arithmetic, reading the seconds fraction as a decimal rather than through a {@code double}, which
   * cannot hold a nanosecond past about 97 days (issue #9338).
   */
  private static CypherDuration parseExact(final Matcher m, final String[] c) {
    try {
      final long months = Math.addExact(Math.multiplyExact(longOf(c[0]), 12L), longOf(c[1]));
      final long days = Math.addExact(Math.multiplyExact(longOf(c[2]), 7L), longOf(c[3]));
      long seconds = Math.addExact(Math.multiplyExact(longOf(c[4]), 3600L), Math.multiplyExact(longOf(c[5]), 60L));
      long nanos = 0;
      if (c[6] != null) {
        final String text = c[6];
        if (text.indexOf('.') < 0)
          // The common stored shape ("PT30S"): no fraction, no BigDecimal
          seconds = Math.addExact(seconds, Long.parseLong(text));
        else {
          final BigDecimal secs = new BigDecimal(text);
          final BigInteger whole = secs.toBigInteger();
          seconds = Math.addExact(seconds, whole.longValueExact());
          // Digits beyond the nanosecond round half away from zero
          nanos = secs.subtract(new BigDecimal(whole)).movePointRight(9).setScale(0, RoundingMode.HALF_UP).longValueExact();
        }
      }
      return new CypherDuration(months, days, seconds, nanos);
    } catch (final ArithmeticException | NumberFormatException e) {
      // a component with more digits than a long holds is an overflow like any other, not a malformed text
      throw new ArithmeticErrorException("Duration overflow: " + m.group());
    }
  }

  private static long longOf(final String component) {
    return component == null ? 0L : Long.parseLong(component);
  }

  public static CypherDuration fromMap(final Map<String, Object> map) {
    // The keys are read case-insensitively, as Neo4j reads them (issue #13923)
    final Map<String, Object> fields = TemporalMapFields.canonicalKeys(map);
    try {
      return fromMapInternal(fields);
    } catch (final ArithmeticException e) {
      throw new ArithmeticErrorException("Duration fields overflow: " + fields);
    }
  }

  private static CypherDuration fromMapInternal(final Map<String, Object> map) {
    // Every field is a number, as Neo4j requires: a null or a String used to read as 0 seconds or be parsed (issue #12297),
    // and an unknown field was dropped
    if (map.isEmpty())
      throw new IllegalArgumentException("At least one temporal unit must be specified.");
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      if (!DURATION_KEYS.contains(entry.getKey()))
        throw new IllegalArgumentException("Unknown field: " + entry.getKey());
      final Object value = entry.getValue();
      if (!(value instanceof Number))
        throw new IllegalArgumentException(
            entry.getKey() + " must be a number value, but was " + (value == null ? "null" : "a " + value.getClass().getSimpleName()));
    }

    // Fast path for single-field durations with integral values (common in bulk operations)
    if (map.size() == 1) {
      final Map.Entry<String, Object> entry = map.entrySet().iterator().next();
      final String key = entry.getKey();
      final Object value = entry.getValue();

      // Only use fast path for integral values; fractional values need cascading via general path
      if (value instanceof Number && !hasFraction((Number) value)) {
        // Common single-field cases
        switch (key) {
          case "seconds":
            return new CypherDuration(0, 0, longOf((Number) value), 0);
          case "minutes":
            return new CypherDuration(0, 0, Math.multiplyExact(longOf((Number) value), 60L), 0);
          case "hours":
            return new CypherDuration(0, 0, Math.multiplyExact(longOf((Number) value), 3600L), 0);
          case "days":
            return new CypherDuration(0, longOf((Number) value), 0, 0);
          case "weeks":
            return new CypherDuration(0, Math.multiplyExact(longOf((Number) value), 7L), 0, 0);
          case "months":
            return new CypherDuration(longOf((Number) value), 0, 0, 0);
          case "years":
            return new CypherDuration(Math.multiplyExact(longOf((Number) value), 12L), 0, 0, 0);
          case "milliseconds":
            return new CypherDuration(0, 0, subSecondSeconds(value, MILLIS_PER_SECOND), subSecondNanos(value, MILLIS_PER_SECOND));
          case "microseconds":
            return new CypherDuration(0, 0, subSecondSeconds(value, MICROS_PER_SECOND), subSecondNanos(value, MICROS_PER_SECOND));
          case "nanoseconds":
            return new CypherDuration(0, 0, subSecondSeconds(value, NANOS_PER_SECOND), subSecondNanos(value, NANOS_PER_SECOND));
        }
      }
    }

    // General case: multiple fields or unrecognized field. Integral fields stay exact in long arithmetic (a double holds
    // whole numbers exactly only to 2^53, so the same value was exact or not depending on how many other keys the map had)
    if (allIntegral(map))
      return fromIntegralMap(map);

    // Fractional fields cascade into the smaller units through floating point
    final double years = map.containsKey("years") ? toDouble(map.get("years")) : 0;
    final double quarters = map.containsKey("quarters") ? toDouble(map.get("quarters")) : 0;
    final double months = map.containsKey("months") ? toDouble(map.get("months")) : 0;
    final double weeks = map.containsKey("weeks") ? toDouble(map.get("weeks")) : 0;
    final double days = map.containsKey("days") ? toDouble(map.get("days")) : 0;
    final double hours = map.containsKey("hours") ? toDouble(map.get("hours")) : 0;
    final double minutes = map.containsKey("minutes") ? toDouble(map.get("minutes")) : 0;
    final double seconds = map.containsKey("seconds") ? toDouble(map.get("seconds")) : 0;
    // Sub-second fields are summed in exact long arithmetic: a double sum loses nanoseconds past 2^53
    final long subSecondSeconds;
    final long subSecondNanos;
    try {
      subSecondSeconds = subSecondSeconds(map);
      subSecondNanos = subSecondNanos(map);
    } catch (final ArithmeticException e) {
      throw new ArithmeticErrorException("Duration sub-second fields overflow: " + map);
    }

    final double totalMonths = years * 12 + quarters * 3 + months;

    return fromComponents(0, totalMonths, weeks, days, hours, minutes, seconds, subSecondSeconds, subSecondNanos);
  }

  private static boolean allIntegral(final Map<String, Object> map) {
    for (final String key : WHOLE_UNIT_KEYS) {
      final Object value = map.get(key);
      if (value != null && !(value instanceof Number number && !hasFraction(number)))
        return false;
    }
    return true;
  }

  private static CypherDuration fromIntegralMap(final Map<String, Object> map) {
    final long totalMonths = Math.addExact(Math.addExact(Math.multiplyExact(wholeOf(map, "years"), 12L),
        Math.multiplyExact(wholeOf(map, "quarters"), 3L)), wholeOf(map, "months"));
    final long totalDays = Math.addExact(Math.multiplyExact(wholeOf(map, "weeks"), 7L), wholeOf(map, "days"));
    final long totalSeconds = Math.addExact(Math.addExact(Math.addExact(Math.multiplyExact(wholeOf(map, "hours"), 3600L),
        Math.multiplyExact(wholeOf(map, "minutes"), 60L)), wholeOf(map, "seconds")), subSecondSeconds(map));
    return new CypherDuration(totalMonths, totalDays, totalSeconds, subSecondNanos(map));
  }

  /**
   * The whole value of a map field. A number outside the long range has no fraction and so reaches the integral paths, where
   * {@code longValue()} would saturate a floating point number at {@code Long.MAX_VALUE} and wrap a BigDecimal or a BigInteger
   * (a JSON parameter past 2^63, or a sum() past the long range) to its low 64 bits, without a word: it overflows instead
   * (issue #14645).
   */
  private static long longOf(final Number number) {
    if (Type.isBeyondLongRange(number))
      throw new ArithmeticException("long overflow: " + number);
    return number.longValue();
  }

  private static long wholeOf(final Map<String, Object> map, final String key) {
    final Object value = map.get(key);
    return value == null ? 0L : longOf((Number) value);
  }

  /** The whole part of a floating point total: past the long range the cast would saturate without a word. */
  private static long wholeOrOverflow(final double total) {
    if (!(total > -0x1p63 && total < 0x1p63))
      throw new ArithmeticErrorException("Duration component overflow: " + total);
    return (long) total;
  }

  /**
   * @param extraSeconds the whole seconds already counted exactly (the carry of the sub-second map fields), added to the seconds
   *                     the floating point components give
   * @param extraNanos   the nanoseconds already counted exactly, below one second per sub-second field
   */
  private static CypherDuration fromComponents(final double years, final double months, final double weeks,
      final double days, final double hours, final double minutes, final double secs, final long extraSeconds,
      final long extraNanos) {
    // Fractional cascading: fractional years → months, fractional months → days, etc.
    double totalMonths = years * 12 + months;
    final long wholeMonths = wholeOrOverflow(totalMonths);
    final double fracMonths = totalMonths - wholeMonths;

    double totalDays = weeks * 7 + days + fracMonths * (365.2425 / 12); // fractional months → average days per month
    final long wholeDays = wholeOrOverflow(totalDays);
    final double fracDays = totalDays - wholeDays;

    double totalSeconds = hours * 3600 + minutes * 60 + secs + fracDays * 86400;
    final long wholeSeconds = wholeOrOverflow(totalSeconds);
    final double fracSeconds = totalSeconds - wholeSeconds;

    final long nanos = Math.round(fracSeconds * 1_000_000_000) + extraNanos;

    return new CypherDuration(wholeMonths, wholeDays, Math.addExact(wholeSeconds, extraSeconds), nanos);
  }

  /**
   * The whole seconds carried by the sub-second map fields {@code milliseconds}, {@code microseconds} and {@code nanoseconds},
   * which {@link #subSecondNanos(Map)} leaves out. Each field is split into whole seconds and a remainder on its own, so no
   * product of the whole field is ever formed: a field reaches as far as the {@code long} it is, whatever other fields the map
   * has. They used to be summed into one nanosecond count first, which a map of two or more fields could not hold past ~292
   * years while a map of one field could (issue #10139).
   */
  private static long subSecondSeconds(final Map<String, Object> map) {
    return Math.addExact(Math.addExact(subSecondSeconds(map.get("milliseconds"), MILLIS_PER_SECOND),
        subSecondSeconds(map.get("microseconds"), MICROS_PER_SECOND)), subSecondSeconds(map.get("nanoseconds"), NANOS_PER_SECOND));
  }

  /** The nanoseconds the sub-second map fields leave below one second each: less than three seconds in all, so the sum cannot overflow. */
  private static long subSecondNanos(final Map<String, Object> map) {
    return subSecondNanos(map.get("milliseconds"), MILLIS_PER_SECOND) + subSecondNanos(map.get("microseconds"), MICROS_PER_SECOND)
        + subSecondNanos(map.get("nanoseconds"), NANOS_PER_SECOND);
  }

  /** The whole seconds in {@code value} units of {@code unitsPerSecond}; zero for a missing field. */
  private static long subSecondSeconds(final Object value, final long unitsPerSecond) {
    if (value == null)
      return 0L;
    if (value instanceof Number number && !hasFraction(number))
      return longOf(number) / unitsPerSecond;
    // a number with a fraction is below 2^52, so its whole part is exact in a long
    return (long) toDouble(value) / unitsPerSecond;
  }

  /**
   * The nanoseconds in {@code value} units of {@code unitsPerSecond} left over once the whole seconds are taken out, the sign
   * of the value: an integral value is exact, a fractional one is rounded to the nearest nanosecond.
   */
  private static long subSecondNanos(final Object value, final long unitsPerSecond) {
    if (value == null)
      return 0L;
    final long nanosPerUnit = NANOS_PER_SECOND / unitsPerSecond;
    if (value instanceof Number number && !hasFraction(number))
      return longOf(number) % unitsPerSecond * nanosPerUnit;
    final double d = toDouble(value);
    final long whole = (long) d;
    return whole % unitsPerSecond * nanosPerUnit + Math.round((d - whole) * nanosPerUnit);
  }

  private static boolean hasFraction(final Number value) {
    final double d = value.doubleValue();
    return d != Math.floor(d);
  }

  public long getMonths() {
    return months;
  }

  public long getDays() {
    return days;
  }

  public long getSeconds() {
    return seconds;
  }

  public int getNanosAdjustment() {
    return nanosAdjustment;
  }

  public CypherDuration add(final CypherDuration other) {
    try {
      return new CypherDuration(Math.addExact(months, other.months), Math.addExact(days, other.days),
          Math.addExact(seconds, other.seconds), (long) nanosAdjustment + other.nanosAdjustment);
    } catch (final ArithmeticException e) {
      throw overflow("add", other);
    }
  }

  public CypherDuration subtract(final CypherDuration other) {
    try {
      return new CypherDuration(Math.subtractExact(months, other.months), Math.subtractExact(days, other.days),
          Math.subtractExact(seconds, other.seconds), (long) nanosAdjustment - other.nanosAdjustment);
    } catch (final ArithmeticException e) {
      throw overflow("subtract", other);
    }
  }

  /**
   * This duration with every component negated: what a leading minus sign does to an ISO text ({@code -P1Y2D}).
   *
   * @throws ArithmeticErrorException when a component is {@code Long.MIN_VALUE} and has no negation
   */
  public CypherDuration negate() {
    try {
      // nanosAdjustment is 0..999_999_999, so its negation cannot overflow: the constructor folds it back into seconds
      return new CypherDuration(Math.negateExact(months), Math.negateExact(days), Math.negateExact(seconds), -(long) nanosAdjustment);
    } catch (final ArithmeticException e) {
      throw new ArithmeticErrorException("Duration overflow: cannot negate " + this);
    }
  }

  private ArithmeticErrorException overflow(final String operation, final Object operand) {
    return new ArithmeticErrorException("Duration overflow: cannot " + operation + " " + operand + " and " + this);
  }

  public CypherDuration multiply(final double factor) {
    if (factor == Math.rint(factor) && Math.abs(factor) < 0x1p62)
      // Integral factor: exact in long arithmetic, so "* 1" is the identity whatever the magnitude
      return multiply((long) factor);
    return scale(decimalOf(factor), BigDecimal.ONE);
  }

  /**
   * Multiplies by an INTEGER operand exactly. The operand used to reach {@link #multiply(double)} as a double, which holds
   * no integer past 2^53, so {@code duration('PT0.000000001S') * 9223372036854775807} multiplied by 2^63 (issue #10198).
   */
  public CypherDuration multiply(final long factor) {
    try {
      return new CypherDuration(Math.multiplyExact(months, factor), Math.multiplyExact(days, factor),
          Math.multiplyExact(seconds, factor), Math.multiplyExact((long) nanosAdjustment, factor));
    } catch (final ArithmeticException e) {
      // The nanosecond product alone can overflow where the whole result fits: one nanosecond times Long.MAX_VALUE
      return scale(BigDecimal.valueOf(factor), BigDecimal.ONE);
    }
  }

  public CypherDuration divide(final double divisor) {
    if (divisor == Math.rint(divisor) && Math.abs(divisor) < 0x1p62)
      return divide((long) divisor);
    return scale(BigDecimal.ONE, decimalOf(divisor));
  }

  /** Divides by an INTEGER operand exactly, for the same reason {@link #multiply(long)} exists (issue #10198). */
  public CypherDuration divide(final long divisor) {
    if (divisor == 0)
      // A raw java.lang.ArithmeticException reached the wire layers as an unrecognised throwable and became a 500;
      // dividing a duration by zero is the caller's mistake, same as 1/0 (issue #5602).
      throw new ArithmeticErrorException("Cannot divide duration by zero");
    if (divisor == 1)
      return this;
    // A divisor that divides every component evenly: exact in long arithmetic, no BigInteger garbage. -1 is left to scale(),
    // which raises on Long.MIN_VALUE / -1 instead of wrapping
    if (divisor != -1 && months % divisor == 0 && days % divisor == 0 && seconds % divisor == 0 && nanosAdjustment % divisor == 0)
      return new CypherDuration(months / divisor, days / divisor, seconds / divisor, nanosAdjustment / divisor);
    return scale(BigDecimal.ONE, BigDecimal.valueOf(divisor));
  }

  private static BigDecimal decimalOf(final double value) {
    if (Double.isNaN(value) || Double.isInfinite(value))
      throw new ArithmeticErrorException("Cannot scale a duration by " + value);
    return BigDecimal.valueOf(value);
  }

  /**
   * Scales every component by {@code numerator / denominator}. A fractional month carries to days at the average month
   * of {@value #AVERAGE_SECONDS_PER_MONTH} seconds (365.2425 / 12 days) and a fractional day to seconds, as Neo4j does.
   * <p>
   * The ratio is held as a fraction of two integers and every carry is kept as an integer multiple of {@code 1/q}, so the
   * one rounding the whole computation makes is the last one, to the nanosecond, truncated toward zero as Neo4j truncates.
   * Each intermediate carry used to be cut at 40 decimal digits first, and the cut, multiplied by the nanoseconds of a day,
   * cost a nanosecond: {@code duration('P1D') / 24} was {@code PT59M59.999999999S} (issue #10198). A double based cascade
   * saturates past the long range and loses nanoseconds past 2^53 (issue #9338); this raises on an unrepresentable result.
   * <p>
   * A floating point operand is read as the shortest decimal that represents it, so {@code * 0.1} scales by one tenth.
   * Neo4j computes the same cascade in double precision, and where its answer and this one differ it is by the binary
   * rounding error of that cascade ({@code duration('P1M') / 100} is {@code PT7H18M17.459999999S} there).
   */
  private CypherDuration scale(final BigDecimal numerator, final BigDecimal denominator) {
    try {
      // numerator / denominator as p / q, q > 0: a decimal is unscaled * 10^-scale
      BigInteger p = numerator.unscaledValue();
      BigInteger q = denominator.unscaledValue();
      final int scaleShift = denominator.scale() - numerator.scale();
      if (scaleShift > 0)
        p = p.multiply(BigInteger.TEN.pow(scaleShift));
      else if (scaleShift < 0)
        q = q.multiply(BigInteger.TEN.pow(-scaleShift));
      if (q.signum() < 0) {
        p = p.negate();
        q = q.negate();
      }

      // BigInteger.divide truncates toward zero and the remainder takes the dividend's sign: every carry keeps the sign of
      // the component it comes from, as Neo4j's cascade does
      final BigInteger[] monthsAndRest = BigInteger.valueOf(months).multiply(p).divideAndRemainder(q);
      // In units of 1/q second
      final BigInteger daySeconds = BigInteger.valueOf(days).multiply(p).multiply(SECONDS_PER_DAY)
          .add(monthsAndRest[1].multiply(BigInteger.valueOf(AVERAGE_SECONDS_PER_MONTH)));
      final BigInteger[] daysAndRest = daySeconds.divideAndRemainder(q.multiply(SECONDS_PER_DAY));
      // In units of 1/q nanosecond
      final BigInteger clockNanos = BigInteger.valueOf(seconds).multiply(NANOS_PER_SECOND_BIG).add(BigInteger.valueOf(nanosAdjustment))
          .multiply(p).add(daysAndRest[1].multiply(NANOS_PER_SECOND_BIG));
      final BigInteger[] secondsAndNanos = clockNanos.divide(q).divideAndRemainder(NANOS_PER_SECOND_BIG);

      return new CypherDuration(monthsAndRest[0].longValueExact(), daysAndRest[0].longValueExact(),
          secondsAndNanos[0].longValueExact(), secondsAndNanos[1].longValueExact());
    } catch (final ArithmeticException e) {
      throw overflow("scale by " + numerator + "/" + denominator, this);
    }
  }

  @Override
  public Object getTemporalProperty(final String name) {
    return switch (name) {
      case "years" -> months / 12;
      case "quarters" -> months / 3;
      case "months" -> months;
      case "weeks" -> days / 7;
      case "days" -> days;
      case "hours" -> seconds / 3600;
      case "minutes" -> seconds / 60;
      case "seconds" -> seconds;
      case "milliseconds" -> subSecondTotal(1_000L, nanosAdjustment / 1_000_000, name);
      case "microseconds" -> subSecondTotal(1_000_000L, nanosAdjustment / 1_000, name);
      case "nanoseconds" -> subSecondTotal(1_000_000_000L, nanosAdjustment, name);
      // "of" variants — remainder after extracting larger units
      case "monthsOfYear" -> months % 12;
      case "monthsOfQuarter" -> months % 3;
      case "quartersOfYear" -> (months / 3) % 4;
      case "daysOfWeek" -> days % 7;
      case "minutesOfHour" -> (seconds / 60) % 60;
      case "secondsOfMinute" -> seconds % 60;
      case "millisecondsOfSecond" -> nanosAdjustment / 1_000_000;
      case "microsecondsOfSecond" -> nanosAdjustment / 1_000;
      case "nanosecondsOfSecond" -> (long) nanosAdjustment;
      default -> null;
    };
  }

  private long subSecondTotal(final long unitsPerSecond, final long fraction, final String name) {
    // A negative duration is a negative 'seconds' plus a positive fraction, so 'seconds * unitsPerSecond' alone can pass
    // Long.MIN_VALUE while the total does not (the duration of exactly Long.MIN_VALUE nanoseconds, issue #13715). Borrowing
    // one second makes both terms non-positive: then an overflow can only mean the total itself does not fit
    long wholeSeconds = seconds;
    long rest = fraction;
    if (wholeSeconds < 0 && rest > 0) {
      ++wholeSeconds;
      rest -= unitsPerSecond;
    }
    try {
      return Math.addExact(Math.multiplyExact(wholeSeconds, unitsPerSecond), rest);
    } catch (final ArithmeticException e) {
      throw new ArithmeticErrorException("Duration " + this + " does not fit the '" + name + "' accessor");
    }
  }

  /**
   * The Cypher ORDER of durations, which {@code ORDER BY}, {@code min()} and {@code max()} use: by average length - a
   * month counts {@value #AVERAGE_SECONDS_PER_MONTH} seconds and a day 86,400 - then, between two durations of the same
   * average length, by months and then by days, so {@code PT24H} sorts before {@code P1D} and {@code PT720H} before
   * {@code P30D} before {@code P1M}. This is Neo4j's order. It used to be component by component, which put {@code P31D}
   * before {@code P1M} and {@code PT25H} before {@code P1D} (issue #10200).
   * <p>
   * An order is all it is: durations are not COMPARABLE in Cypher, so {@code <} and {@code >} on two of them answer null,
   * and only {@code =} and {@code <>} compare them, component by component ({@code P1D <> PT24H}).
   */
  @Override
  public int compareTo(final CypherTemporalValue other) {
    if (other instanceof CypherDuration d) {
      int cmp = compareAverageLength(d);
      if (cmp != 0)
        return cmp;
      cmp = Long.compare(months, d.months);
      if (cmp != 0)
        return cmp;
      cmp = Long.compare(days, d.days);
      if (cmp != 0)
        return cmp;
      // Same months, days and average length: the clock part is the same too
      return 0;
    }
    throw new IllegalArgumentException("Cannot compare Duration with " + other.getClass().getSimpleName());
  }

  private int compareAverageLength(final CypherDuration d) {
    try {
      final long thisSeconds = Math.addExact(Math.addExact(Math.multiplyExact(months, AVERAGE_SECONDS_PER_MONTH),
          Math.multiplyExact(days, 86_400L)), seconds);
      final long otherSeconds = Math.addExact(Math.addExact(Math.multiplyExact(d.months, AVERAGE_SECONDS_PER_MONTH),
          Math.multiplyExact(d.days, 86_400L)), d.seconds);
      final int cmp = Long.compare(thisSeconds, otherSeconds);
      return cmp != 0 ? cmp : Integer.compare(nanosAdjustment, d.nanosAdjustment);
    } catch (final ArithmeticException e) {
      // Past ~3.5 billion years of months: exact, off the common path
      final int cmp = averageLengthSeconds().compareTo(d.averageLengthSeconds());
      return cmp != 0 ? cmp : Integer.compare(nanosAdjustment, d.nanosAdjustment);
    }
  }

  private BigInteger averageLengthSeconds() {
    return BigInteger.valueOf(months).multiply(BigInteger.valueOf(AVERAGE_SECONDS_PER_MONTH))
        .add(BigInteger.valueOf(days).multiply(SECONDS_PER_DAY)).add(BigInteger.valueOf(seconds));
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder("P");
    final long years = months / 12;
    final long remMonths = months % 12;

    if (years != 0)
      sb.append(years).append('Y');
    if (remMonths != 0)
      sb.append(remMonths).append('M');
    if (days != 0)
      sb.append(days).append('D');

    if (seconds != 0 || nanosAdjustment != 0) {
      sb.append('T');
      // When seconds < 0 and nanosAdjustment > 0, the effective time is (seconds + nanos/1e9),
      // which is less negative than seconds alone. We need to use the effective value for h/m extraction.
      long effectiveSecs = seconds;
      int effectiveNanos = nanosAdjustment;
      if (seconds < 0 && nanosAdjustment > 0) {
        effectiveSecs = seconds + 1;
        effectiveNanos = 1_000_000_000 - nanosAdjustment;
      }
      final long h = effectiveSecs / 3600;
      final long m = (effectiveSecs % 3600) / 60;
      final long s = effectiveSecs % 60;
      if (h != 0)
        sb.append(h).append('H');
      if (m != 0)
        sb.append(m).append('M');
      if (s != 0 || effectiveNanos != 0)
        appendSecondsWithFraction(sb, s, effectiveNanos, seconds < 0 && nanosAdjustment > 0);
    }

    // Empty duration
    if (sb.length() == 1)
      sb.append("T0S");

    return sb.toString();
  }

  /**
   * Append seconds with nanosecond fraction.
   * When negativeAdjusted is true, s and nanos represent the already-adjusted values
   * (s is negative, nanos is the positive fractional part of the negative number).
   */
  private static void appendSecondsWithFraction(final StringBuilder sb, final long s, final int nanos,
      final boolean negativeAdjusted) {
    if (nanos == 0) {
      sb.append(s).append('S');
      return;
    }
    if (s == 0 && negativeAdjusted)
      sb.append("-0.").append(formatNanos(nanos)).append('S');
    else
      sb.append(s).append('.').append(formatNanos(nanos)).append('S');
  }

  /**
   * Nine-digit, zero-padded fraction with the trailing zeros dropped. This string is the storage encoding
   * ({@link TemporalUtil#toCoreJavaType(Object)} writes {@code toString()}, {@link #parse(String)} reads it back), so the
   * digits must be ASCII whatever the JVM default locale: {@code String.format("%09d")} localized them, and under
   * {@code ar-SA} or {@code fa-IR} the stored value no longer parsed as a duration (issue #8387).
   */
  private static String formatNanos(final int nanos) {
    int value = Math.abs(nanos);
    int digits = 9;
    while (value % 10 == 0 && digits > 1) {
      value /= 10;
      digits--;
    }
    final char[] buffer = new char[digits];
    for (int i = digits - 1; i >= 0; i--) {
      buffer[i] = (char) ('0' + value % 10);
      value /= 10;
    }
    return new String(buffer);
  }

  @Override
  public boolean equals(final Object obj) {
    if (this == obj) return true;
    if (!(obj instanceof CypherDuration other)) return false;
    return months == other.months && days == other.days && seconds == other.seconds && nanosAdjustment == other.nanosAdjustment;
  }

  @Override
  public int hashCode() {
    return Objects.hash(months, days, seconds, nanosAdjustment);
  }
}
