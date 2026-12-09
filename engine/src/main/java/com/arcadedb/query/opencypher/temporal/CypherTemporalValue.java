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

import com.arcadedb.exception.TypeMismatchException;

/**
 * Common interface for all OpenCypher temporal value types.
 * Temporal values support property access (e.g., date.year, time.hour)
 * and can be compared and used in arithmetic with durations.
 */
public interface CypherTemporalValue extends Comparable<CypherTemporalValue> {

  /**
   * Access a named property of this temporal value.
   * For example, date.year, time.hour, duration.months, etc.
   */
  Object getTemporalProperty(String name);

  /**
   * Access a named property of this temporal value, refusing a name that is not one of its fields.
   * <p>
   * A temporal value has a fixed set of fields: Neo4j answers a type error for any other name, where
   * {@link #getTemporalProperty(String)} answers null. The property access of a query uses this one, so
   * {@code datetime('2020-01-01T00:00:00').name} is a type error here too (issue #13811); the callers that
   * ask for a field that may be absent - {@code date()} built from another temporal, for one - keep using
   * {@link #getTemporalProperty(String)}.
   *
   * @param name the field to read
   *
   * @return the value of the field
   *
   * @throws TypeMismatchException if the temporal value has no such field
   */
  default Object getTemporalPropertyOrThrow(final String name) {
    Object value = getTemporalProperty(name);
    if (value == null) {
      // Neo4j reads the field name case-insensitively: date().YEAR is the year (issue #13915). Looked up only on a miss, so a
      // name spelled as the accessors spell it costs nothing more
      final String canonical = TemporalPropertyNames.canonical(name);
      if (canonical != null && !canonical.equals(name))
        value = getTemporalProperty(canonical);
      if (value == null)
        throw new TypeMismatchException("No such field: " + name);
    }
    return value;
  }

  /**
   * The {@code java.time} value a Cypher date, time or datetime wraps, or {@code value} itself for anything else. The one conversion
   * the wire protocols (Bolt, gRPC, Postgres) apply before they encode a value, so a property read through Cypher is sent as the
   * same type as through SQL (issue #11955). A {@link CypherDuration} is returned as is: no single {@code java.time} type holds
   * its months, days and seconds, and each protocol has its own encoding for it.
   */
  static Object toJavaTime(final Object value) {
    // a single check for the common case: the wire protocols call this for every cell they encode
    if (!(value instanceof CypherTemporalValue))
      return value;

    if (value instanceof CypherDate date)
      return date.getValue();
    if (value instanceof CypherLocalDateTime localDateTime)
      return localDateTime.getValue();
    if (value instanceof CypherDateTime dateTime)
      return dateTime.getValue();
    if (value instanceof CypherLocalTime localTime)
      return localTime.getValue();
    if (value instanceof CypherTime time)
      return time.getValue();
    return value;
  }
}
