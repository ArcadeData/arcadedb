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
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * The names of the components of a temporal value ({@code date.year}, {@code duration.minutesOfHour}) and the keys of the maps that build one
 * ({@code datetime({epochMillis: ...})}). The reference implementation reads them case-insensitively ({@code date().YEAR}, {@code datetime().Hour},
 * {@code duration({DAYS: 2})}; the neo4j JDBC driver's {@code EXTRACT} translation writes the first, the neo4j-migrations tool the second), so
 * every spelling is mapped to the one the accessors and the constructors switch on.
 */
public final class TemporalPropertyNames {
  private static final String[] NAMES = {
      "year",
      "month",
      "day",
      "quarter",
      "week",
      "weekYear",
      "dayOfWeek",
      "weekDay",
      "ordinalDay",
      "dayOfQuarter",
      "quarterDay",
      "hour",
      "minute",
      "second",
      "millisecond",
      "microsecond",
      "nanosecond",
      "timezone",
      "offset",
      "offsetMinutes",
      "offsetSeconds",
      "epochSeconds",
      "epochMillis",
      "years",
      "quarters",
      "months",
      "weeks",
      "days",
      "hours",
      "minutes",
      "seconds",
      "milliseconds",
      "microseconds",
      "nanoseconds",
      "monthsOfYear",
      "monthsOfQuarter",
      "quartersOfYear",
      "daysOfWeek",
      "minutesOfHour",
      "secondsOfMinute",
      "millisecondsOfSecond",
      "microsecondsOfSecond",
      "nanosecondsOfSecond",
      // the other keys of a constructor map: a base value to start from
      "date", "time", "datetime"
  };

  private static final Map<String, String> BY_LOWER_CASE = new HashMap<>();

  static {
    for (final String name : NAMES)
      BY_LOWER_CASE.put(name.toLowerCase(Locale.ROOT), name);
  }

  private TemporalPropertyNames() {
  }

  /** The name as the accessors spell it, whatever its case; a name no component has is returned as it is. */
  public static String canonical(final String name) {
    if (name == null)
      return null;
    final String canonical = BY_LOWER_CASE.get(name.toLowerCase(Locale.ROOT));
    return canonical != null ? canonical : name;
  }

  /**
   * The keys of a constructor or adjustment map in the spelling the constructors read: the map itself when each key already is, otherwise a
   * copy (a key that is no name stays as it is, so the constructor refuses it as it did).
   */
  public static Map<String, Object> canonicalKeys(final Map<String, Object> map) {
    if (map == null)
      return null;
    boolean changed = false;
    for (final String key : map.keySet())
      if (key != null && !canonical(key).equals(key)) {
        changed = true;
        break;
      }
    if (!changed)
      return map;
    final Map<String, Object> copy = new LinkedHashMap<>(map.size() * 2);
    for (final Map.Entry<String, Object> entry : map.entrySet()) {
      final String key = entry.getKey() == null ? null : canonical(entry.getKey());
      // two spellings of one key (seconds and SECONDS) would keep whichever came last: refused, as Neo4j refuses year and YEAR
      if (copy.containsKey(key))
        throw new IllegalArgumentException("cannot re-assign " + key);
      copy.put(key, entry.getValue());
    }
    return copy;
  }
}
