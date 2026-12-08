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

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * The names of the components of a temporal value ({@code date.year}, {@code duration.minutesOfHour}) by their lower-case
 * spelling. Neo4j reads them case-insensitively ({@code date().YEAR}, {@code datetime().Hour}; the neo4j JDBC driver's
 * {@code EXTRACT} translation writes the first), while the accessors switch on the lower-camel spelling (issue #13915).
 * <p>
 * Used by {@link CypherTemporalValue#getTemporalPropertyOrThrow(String)} only, the method every property access of a query
 * goes through. This is a different set of names from the keys of a constructor map ({@code weekYear}, {@code offset},
 * {@code monthsOfYear} are only components), which {@link TemporalMapFields} respells on its own.
 */
final class TemporalPropertyNames {
  // Every name a getTemporalProperty() switch answers, in any of the six temporal types (CypherDate, CypherDateTime,
  // CypherLocalDateTime, CypherTime, CypherLocalTime, CypherDuration): a component added to one of those switches is added
  // here too, or only its exact spelling is read
  private static final String[] NAMES = {
      "year", "month", "day", "quarter", "week", "weekYear", "dayOfWeek", "weekDay", "ordinalDay", "dayOfQuarter", "quarterDay",
      "hour", "minute", "second", "millisecond", "microsecond", "nanosecond",
      "timezone", "offset", "offsetMinutes", "offsetSeconds", "epochSeconds", "epochMillis",
      "years", "quarters", "months", "weeks", "days", "hours", "minutes", "seconds", "milliseconds", "microseconds", "nanoseconds",
      "monthsOfYear", "monthsOfQuarter", "quartersOfYear", "daysOfWeek", "minutesOfHour", "secondsOfMinute", "millisecondsOfSecond",
      "microsecondsOfSecond", "nanosecondsOfSecond" };

  private static final Map<String, String> BY_LOWER_CASE = byLowerCase();

  private TemporalPropertyNames() {
  }

  private static Map<String, String> byLowerCase() {
    final Map<String, String> names = new HashMap<>(NAMES.length * 2);
    for (final String name : NAMES)
      names.put(name.toLowerCase(Locale.ROOT), name);
    return Map.copyOf(names);
  }

  /**
   * The spelling the accessors switch on of the component {@code name} names in another case, or null when no component has
   * that name. Called only once the name as written has answered nothing, so a correctly spelled name never pays the
   * lower-casing.
   */
  static String canonical(final String name) {
    return name == null ? null : BY_LOWER_CASE.get(name.toLowerCase(Locale.ROOT));
  }
}
