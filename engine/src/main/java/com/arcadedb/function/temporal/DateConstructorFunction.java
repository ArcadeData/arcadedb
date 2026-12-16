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
package com.arcadedb.function.temporal;

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.function.cypher.CypherFunctionHelper.Clock;

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.TemporalMapFields;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.CommandContext;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Map;

/**
 * date() constructor function - creates a CypherDate from a string, map, or temporal value.
 */
@SuppressWarnings("unchecked")
public class DateConstructorFunction implements StatelessFunction {
  private final Clock clock;

  /** The statement clock: {@code date()} and {@code date.statement()}. */
  public DateConstructorFunction() {
    this(Clock.STATEMENT);
  }

  /**
   * @param clock {@code Clock.TRANSACTION} for {@code date.transaction()}, which answers the same instant in every statement of a transaction
   *              (issue #13852), {@code Clock.REALTIME} for {@code date.realtime()}, which reads the wall clock at each evaluation
   *              (issue #13853)
   */
  public DateConstructorFunction(final Clock clock) {
    this.clock = clock;
  }

  @Override
  public String getName() {
    return "date";
  }

  @Override
  public int getMinArgs() {
    return 0;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    // No argument means "now". checkArity() lets a null array through for a zero-minimum function, so treat it as empty
    // rather than dereferencing it (issue #5602).
    if (args == null || args.length == 0)
      return CypherFunctionHelper.getClockValue(context, "date", clock);
    if (args[0] == null)
      return null;
    if (args[0] instanceof String) {
      final String str = (String) args[0];
      try {
        return CypherDate.parse(str);
      } catch (final Exception e) {
        try {
          return new CypherDate(CypherFunctionHelper.getClockTime(context, ZoneId.of(str), clock).toLocalDate());
        } catch (final Exception e2) {
          // Neither a valid date nor a valid timezone: determined entirely by the supplied string, so it is a
          // client error (HTTP 400) rather than a CommandExecutionException (HTTP 500). See issue #5794.
          throw new CommandSemanticException("date() cannot parse '" + str + "' as a date or timezone");
        }
      }
    }
    if (args[0] instanceof Map) {
      final Map<String, Object> map = TemporalMapFields.canonicalKeys((Map<String, Object>) args[0]);
      // A map holding only a timezone is the current date in that zone (issue #12297): it used to read as a map
      // with no year, which defaulted to January 1 of the current year
      try {
        if (map.size() == 1 && map.containsKey("timezone") && map.get("timezone") != null) {
          final ZonedDateTime now = CypherFunctionHelper.getClockTime(context, TemporalUtil.parseZone(map.get("timezone").toString()), clock);
          return new CypherDate(now.toLocalDate());
        }
        return CypherDate.fromMap(map);
      } catch (final DateTimeException | IllegalArgumentException e) {
        // A field outside its range (month 13, week 54 of any year, February 30) is the caller's error, not an internal one
        throw new CommandSemanticException("date() " + e.getMessage());
      }
    }
    // A native temporal (a parameter a driver sent, a value read off a map or a list) is the Cypher temporal its literal is (issue #13569)
    final Object temporal = TemporalUtil.fromCoreJavaType(args[0]);
    if (temporal instanceof CypherDate)
      return temporal;
    if (temporal instanceof CypherLocalDateTime)
      return new CypherDate(((CypherLocalDateTime) temporal).getValue().toLocalDate());
    if (temporal instanceof CypherDateTime)
      return new CypherDate(((CypherDateTime) temporal).getValue().toLocalDate());
    if (temporal instanceof CypherTemporalValue) {
      // Generic temporal -> extract date part
      final CypherTemporalValue tv = (CypherTemporalValue) temporal;
      final Object year = tv.getTemporalProperty("year");
      if (year != null)
        return new CypherDate(LocalDate.of(((Number) year).intValue(),
            ((Number) tv.getTemporalProperty("month")).intValue(),
            ((Number) tv.getTemporalProperty("day")).intValue()));
    }
    // Not a String, Map, or any recognized temporal type: determined entirely by the supplied argument, so it is
    // a client error (HTTP 400) rather than a CommandExecutionException (HTTP 500). See issue #5910.
    throw new CommandSemanticException("date() expects a string, map, or temporal argument");
  }
}
