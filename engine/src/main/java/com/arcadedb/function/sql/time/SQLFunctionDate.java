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
package com.arcadedb.function.sql.time;

import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.utility.DateUtils;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Set;

/**
 * Builds a date object from the format passed as a number or a string. If no arguments are passed, then the system date is built (like sysdate() function).
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 * @see SQLFunctionSysdate
 */
public class SQLFunctionDate extends SQLFunctionAbstract {
  public static final String NAME = "date";

  private static final Set<String> OPTIONS = Set.of("format", "timezone");

  /**
   * Get the date at construction to have the same date for all the iteration.
   */
  public SQLFunctionDate() {
    super(NAME);
  }

  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    final LocalDateTime date;

    if (params.length == 0 || params[0] == null)
      // the instant as a UTC wall clock, which is how the engine stores a DATETIME - the same reading as sysdate() (issue #8892)
      date = LocalDateTime.now(ZoneOffset.UTC);
    else if (params[0] instanceof Number number)
      // issue #10850: a whole number of milliseconds - longValue() read 1.9 as 1. Read as a UTC wall clock, like sysdate() above
      // and a DATETIME property, not in the JVM zone: getDate() converts it back as UTC, so date(n).asLong() is n (issue #14606)
      date = LocalDateTime.ofInstant(Instant.ofEpochMilli(requireWholeLongArgument(NAME, number, "millis")), ZoneOffset.UTC);
    else if (params[0] instanceof String dateAsString) {
      try {
        // params[1] can be a format string (positional) or a full options map { format, timezone }.
        String format = null;
        String timezone = null;

        if (params.length > 1 && params[1] != null) {
          if (params[1] instanceof Map<?, ?> rawMap) {
            final FunctionOptions opts = new FunctionOptions(NAME, rawMap, OPTIONS);
            format = opts.getString("format", null);
            timezone = opts.getString("timezone", null);
          } else {
            format = params[1].toString();
            if (params.length > 2 && params[2] != null)
              timezone = params[2].toString();
          }
        }

        if (format == null) {
          // No format named by the caller: the shared write-path chain decides, so date() reads every spelling an
          // INSERT accepts - including the SQL timestamp with a fractional second. This used to guess the pattern
          // from the string's LENGTH and answer null for anything that matched neither, which is how
          // date('2024-02-29 13:45:10.123456') became an empty result (issue #8090). The `timezone` option keeps
          // the effect it had here before: none, since this chain reads no zone out of a text that names none - it is
          // the zone such a text was written in on the explicit-format path below (issue #10596).
          // It is still CHECKED, though. Before this chain existed, a length-matched string went through
          // formatterFor(), so an unknown zone id was reported as a client error even on this path; an id that
          // cannot exist is a mistake in the call whether or not this branch has anything to apply it to, and
          // quietly ignoring it is the thing issue #6388 set out to stop.
          validateZone(timezone);

          date = DateUtils.parseDateTime(context.getDatabase(), dateAsString);
        } else
          // The same rule as the chain above, for the pattern the caller named (issue #10596): a text that names an offset or a
          // zone is stored as the instant it names, and `timezone` is where a text that names none was written
          date = DateUtils.parseDateTimeWithFormat(dateAsString, formatterFor(format), timezone == null ? null : zoneOf(timezone));
      } catch (final DateTimeParseException e) {
        // THE VALUE DOES NOT MATCH THE FORMAT: NOT AN ERROR, THE DOCUMENTED ANSWER IS NULL. THE ARGUMENTS THEMSELVES
        // BEING WRONG IS A DIFFERENT STORY AND IS RAISED BY formatterFor() BELOW.
        return null;
      }
    } else
      return null;

    return DateUtils.getDate(date, context.getDatabase().getSerializer().getDateTimeImplementation());
  }

  /**
   * Builds the formatter for the requested pattern. A malformed pattern ({@code IllegalArgumentException} out of
   * {@code appendPattern}) and an unknown zone id ({@code ZoneRulesException}, a {@link DateTimeException} but NOT a
   * {@link DateTimeParseException}, see {@link #zoneOf}) both escaped the caller's catch and surfaced as raw JDK exceptions - an
   * HTTP 500 for what is a mistake in the call (issue #6388). They are raised here as a typed client error instead,
   * deliberately NOT folded into the {@code return null} above: a value that does not match its format is an
   * ordinary miss, a format that cannot exist is a query to fix.
   */
  private static DateTimeFormatter formatterFor(final String format) {
    try {
      return DateUtils.getFormatter(format);
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException(NAME + "() received an invalid date format '" + format + "': " + e.getMessage(), e);
    }
  }

  /**
   * Refuses a zone id that does not exist, for the no-format path: it has no formatter to hang a zone on, so it has
   * nothing to do with the resolved value - but a named id that cannot exist is a mistake in the call and has been
   * reported as one since issue #6388.
   */
  private static void validateZone(final String timezone) {
    if (timezone != null)
      zoneOf(timezone);
  }

  private static ZoneId zoneOf(final String timezone) {
    try {
      return ZoneId.of(timezone);
    } catch (final DateTimeException e) {
      throw new IllegalArgumentException(NAME + "() received an unknown time zone id '" + timezone + "'", e);
    }
  }

  /**
   * A date built from an argument depends on that argument and on the database's datetime format and zone, which stay fixed while
   * a statement executes; with no argument, or a null one, it is the clock (issue #13523).
   */
  @Override
  public boolean isConstantForArguments(final Object[] arguments) {
    return arguments.length > 0 && arguments[0] != null;
  }

  public String getSyntax() {
    return "date([<date-as-number-or-string> [, <format> | { format: '...', timezone: '...' } [, <timezone>]]])";
  }
}
