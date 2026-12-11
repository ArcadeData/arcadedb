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
package com.arcadedb.query.sql.method.misc;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.method.AbstractSQLMethod;
import com.arcadedb.utility.DateUtils;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAdjusters;
import java.util.Calendar;
import java.util.Date;

import static java.time.temporal.ChronoUnit.DAYS;
import static java.time.temporal.ChronoUnit.MILLIS;

/**
 * Modifies the precision of a datetime.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLMethodPrecision extends AbstractSQLMethod {

  public static final String NAME = "precision";

  public SQLMethodPrecision() {
    super(NAME, 1, 1);
  }

  @Override
  public Object execute(final Object value, final Identifiable currentRecord, final CommandContext context,
      final Object[] params) {
    if (params == null || params.length == 0 || params[0] == null)
      throw new IllegalArgumentException("precision method was expecting the time unit");

    final ChronoUnit targetPrecision = DateUtils.parsePrecision(params[0].toString());

    if (value == null)
      return null;
    else if (value instanceof LocalDateTime localDateTime)
      return truncate(localDateTime, targetPrecision);
    else if (value instanceof ZonedDateTime zonedDateTime)
      return ZonedDateTime.ofLocal(truncate(zonedDateTime.toLocalDateTime(), targetPrecision), zonedDateTime.getZone(),
          zonedDateTime.getOffset());
    else if (value instanceof Instant instant)
      return targetPrecision.compareTo(DAYS) <= 0 ?
          instant.truncatedTo(targetPrecision) :
          truncate(LocalDateTime.ofInstant(instant, ZoneOffset.UTC), targetPrecision).toInstant(ZoneOffset.UTC);
    else if (value instanceof LocalDate localDate)
      // a date holds no time, so a unit of a day or less leaves it as it is (issue #14882)
      return targetPrecision.compareTo(DAYS) <= 0 ? localDate : truncate(localDate.atStartOfDay(), targetPrecision).toLocalDate();
    else if (value instanceof Date date)
      // from the epoch milliseconds, not Date.toInstant(): java.sql.Date and java.sql.Time refuse that one with an
      // UnsupportedOperationException, a server fault for the caller's value
      return targetPrecision == MILLIS ? value : truncateEpochMillis(date.getTime(), targetPrecision);
    else if (value instanceof Calendar calendar)
      return targetPrecision == MILLIS ? calendar : truncateEpochMillis(calendar.getTimeInMillis(), targetPrecision);

    // a value that holds no time is the caller's receiver, not a server fault (issue #12020)
    throw new TypeMismatchException("precision() expects a date or a datetime, but received " + value.getClass().getSimpleName() + " "
        + InvalidArgumentException.quote(value));
  }

  /**
   * The UTC datetime of {@code epochMillis} truncated to {@code unit}, as a {@link Date} or a {@link Calendar} receiver is read.
   */
  private static LocalDateTime truncateEpochMillis(final long epochMillis, final ChronoUnit unit) {
    return truncate(LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC), unit);
  }

  /**
   * {@link LocalDateTime#truncatedTo} refuses a unit longer than a day (issue #14882): a week starts on Monday, as the ISO week
   * {@code date.field(t, 'week')} counts, a month on its first day and a year on January 1st.
   */
  private static LocalDateTime truncate(final LocalDateTime value, final ChronoUnit unit) {
    return switch (unit) {
      case WEEKS -> value.truncatedTo(DAYS).with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY));
      case MONTHS -> value.truncatedTo(DAYS).withDayOfMonth(1);
      case YEARS -> value.truncatedTo(DAYS).withDayOfYear(1);
      default -> value.truncatedTo(unit);
    };
  }
}
