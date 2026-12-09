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

import com.arcadedb.database.Document;
import com.arcadedb.exception.SchemaException;
import com.google.gson.JsonObject;

import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The limit on how deep a value kept in the schema can be nested: the custom values of a type and of a property, and the default
 * value of a property. They are written to {@code schema.json} as they are, and the JSON readers of the tools around the engine
 * stop at 255 levels, so a value nested further leaves a file those readers cannot read. The limit leaves room for the levels
 * the schema document adds around a value (a property custom value sits 6 levels below the root).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class SchemaValueNesting {
  /** The deepest value accepted, counted in nested maps and collections (a scalar is level 0). It is the SQL expression default. */
  static final int MAX_DEPTH = 200;

  private SchemaValueNesting() {
  }

  /** The refusal of a value for which {@link #isTooDeep} answered true; {@code what} names it, as in "the custom value 'k' of type 'T'". */
  static SchemaException refusal(final String what) {
    return new SchemaException("Cannot set " + what + ": the value is nested more than " + MAX_DEPTH + " levels");
  }

  /** Whether {@code value} is nested deeper than {@link #MAX_DEPTH}, or contains itself. Never goes further down than the limit. */
  static boolean isTooDeep(final Object value) {
    // a scalar, by far the commonest value, is answered before anything is allocated
    if (membersOf(value) == null)
      return false;
    return exceeds(value, 0, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  /**
   * @param depth the containers entered above {@code value}
   * @param path  the containers entered above {@code value}, by identity: one met again below itself is a value that never ends,
   *              unless it is a document
   */
  private static boolean exceeds(final Object value, final int depth, final Set<Object> path) {
    // a document met again below itself is written as its reference, not expanded again, so it holds no more levels
    if (value instanceof Document && path.contains(value))
      return false;
    final Iterable<?> members = membersOf(value);
    if (members == null)
      return false;
    if (depth >= MAX_DEPTH || !path.add(value))
      return true;
    for (final Object member : members)
      if (member != null && exceeds(member, depth + 1, path))
        return true;
    path.remove(value);
    return false;
  }

  /** The values {@code value} holds, or {@code null} when it holds none: a scalar, which is not nested. */
  private static Iterable<?> membersOf(final Object value) {
    if (value instanceof Map<?, ?> map)
      return map.values();
    // written as the JSON of its properties, so the levels of those count
    if (value instanceof Document document)
      return document.toMap(false).values();
    if (value instanceof Iterable<?> iterable)
      return iterable;
    if (value instanceof JsonObject json)
      return json.asMap().values();
    if (value instanceof Object[] array)
      return Arrays.asList(array);
    // written as a JSON array too: a level that holds no more
    if (value != null && value.getClass().isArray())
      return Collections.emptyList();
    return null;
  }
}
