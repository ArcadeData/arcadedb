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
package com.arcadedb.function.date;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.utility.DateUtils;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.Locale;

/**
 * Abstract base class for date functions.
 * All date functions share the "date." namespace prefix.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public abstract class AbstractDateFunction implements StatelessFunction {
  protected static final String NAMESPACE = "date";

  // Common time units
  public static final String UNIT_MS = "ms";
  public static final String UNIT_S = "s";
  public static final String UNIT_M = "m";
  public static final String UNIT_H = "h";
  public static final String UNIT_D = "d";

  /**
   * Returns the simple name without namespace prefix.
   */
  protected abstract String getSimpleName();

  @Override
  public String getName() {
    return NAMESPACE + "." + getSimpleName();
  }

  /**
   * Converts a timestamp value to milliseconds.
   * Handles various input types (Long, Date, Instant, etc.)
   */
  protected long toMillis(final Object timestamp) {
    if (timestamp == null) {
      return System.currentTimeMillis();
    }
    if (timestamp instanceof Long) {
      return (Long) timestamp;
    }
    if (timestamp instanceof Number) {
      // Issue #10850: a whole number of milliseconds - longValue() read 1.9 as 1
      return CypherFunctionHelper.requireWholeNumberArgument(timestamp, getName(), "timestamp");
    }
    if (timestamp instanceof Date) {
      return ((Date) timestamp).getTime();
    }
    if (timestamp instanceof Instant) {
      return epochMillis((Instant) timestamp);
    }
    if (timestamp instanceof ZonedDateTime) {
      return epochMillis(((ZonedDateTime) timestamp).toInstant());
    }
    if (timestamp instanceof LocalDateTime) {
      return epochMillis(((LocalDateTime) timestamp).atZone(ZoneId.systemDefault()).toInstant());
    }
    // Try parsing as string
    try {
      return Long.parseLong(timestamp.toString());
    } catch (final NumberFormatException e) {
      throw new IllegalArgumentException("Cannot convert to timestamp: " + timestamp);
    }
  }

  /**
   * The milliseconds since the epoch of {@code instant}. A datetime past about year 292278994 has none that a long holds, and
   * {@link Instant#toEpochMilli()} threw a bare ArithmeticException for it, a server fault for the caller's value (issue #14882).
   */
  protected long epochMillis(final Instant instant) {
    try {
      return instant.toEpochMilli();
    } catch (final ArithmeticException e) {
      throw new IllegalArgumentException(getName() + "() cannot represent " + instant
          + " as milliseconds since the epoch: it is out of the range of a timestamp", e);
    }
  }

  /**
   * Whether {@link #toMillis(Object)} reads {@code timestamp} as a point in time (a {@link Date}, {@link Instant},
   * {@link ZonedDateTime} or {@link LocalDateTime}) rather than as a count (a number or its text). A time unit argument says what a
   * count is counted in, so it must not scale a point in time, which {@link #toMillis(Object)} already answers in milliseconds.
   */
  protected static boolean isPointInTime(final Object timestamp) {
    return timestamp instanceof Date || timestamp instanceof Instant || timestamp instanceof ZonedDateTime
        || timestamp instanceof LocalDateTime;
  }

  /**
   * Converts a unit string to milliseconds multiplier.
   */
  protected long unitToMillis(final String unit) {
    if (unit == null)
      return 1; // default to milliseconds

    return switch (unit.toLowerCase(Locale.ROOT)) {
      case UNIT_MS, "millis", "milliseconds" -> 1L;
      case UNIT_S, "sec", "seconds" -> 1000L;
      case UNIT_M, "min", "minutes" -> 60_000L;
      case UNIT_H, "hour", "hours" -> 3_600_000L;
      case UNIT_D, "day", "days" -> 86_400_000L;
      default -> throw new IllegalArgumentException("Unknown time unit: " + unit);
    };
  }

  /**
   * Gets a DateTimeFormatter for the given pattern, with default if null.
   * <p>
   * Delegates to {@link DateUtils#getFormatter(String)} rather than calling {@code DateTimeFormatter.ofPattern()}:
   * that binds {@code Locale.getDefault(Locale.Category.FORMAT)}, so the same query would render a textual pattern
   * field ({@code MMM}, {@code EEE}) differently on two nodes of the same cluster. A query result must not depend on
   * which node answered it, so the locale is pinned exactly as it is for the storage formats (issue #7144). The
   * delegation also reuses the bounded formatter cache instead of building one formatter per call.
   */
  protected DateTimeFormatter getFormatter(final String format) {
    if (format == null || format.isEmpty()) {
      return DateTimeFormatter.ISO_LOCAL_DATE_TIME;
    }
    return DateUtils.getFormatter(format);
  }
}
