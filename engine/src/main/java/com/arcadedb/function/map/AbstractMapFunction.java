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
package com.arcadedb.function.map;

import com.arcadedb.database.Document;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Abstract base class for map functions.
 * All map functions share the "map." namespace prefix.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public abstract class AbstractMapFunction implements StatelessFunction {
  protected static final String NAMESPACE = "map";

  /**
   * Returns the simple name without namespace prefix.
   */
  protected abstract String getSimpleName();

  @Override
  public String getName() {
    return NAMESPACE + "." + getSimpleName();
  }

  /**
   * Safely extract a Map from an argument. A node or relationship is the map of its properties, as for an APOC map argument.
   */
  @SuppressWarnings("unchecked")
  protected Map<String, Object> asMap(final Object arg) {
    if (arg == null)
      return null;
    if (arg instanceof Map) {
      return (Map<String, Object>) arg;
    }
    // The properties only (no @rid, @type and the other metadata entries Document.toMap() adds), read in one pass over the record
    // header: a get() per property name walks the header again for each one. Only a node or relationship argument pays for the
    // copy, a map argument is read as it is
    if (arg instanceof Document document)
      return document.toMap(false);
    throw new IllegalArgumentException("Expected a map, got " + arg.getClass().getSimpleName());
  }

  /** A copy the function can write to; an empty map for a null one. */
  protected static Map<String, Object> copyOf(final Map<String, Object> map) {
    return map == null ? new LinkedHashMap<>() : new LinkedHashMap<>(map);
  }

  /** The entry of a key and a value, a null key skipped and any other key read as its text (APOC: 1 is the key "1"). */
  protected static void put(final Map<String, Object> map, final Object key, final Object value) {
    if (key != null)
      map.put(String.valueOf(key), value);
  }

  /** A list argument that cannot be null: APOC reads it as a LIST and fails on null. */
  protected List<Object> requireList(final Object arg, final String name) {
    final List<Object> list = CypherFunctionHelper.asListOrNull(arg);
    if (list == null)
      throw new IllegalArgumentException(getName() + "() the " + name + " must be a list");
    return list;
  }

  /** The alternating keys and values of a list put into a map: an odd list is an error, a null key skips its pair, a null value is kept. */
  protected Map<String, Object> withKeyValues(final Map<String, Object> map, final List<Object> keysAndValues) {
    if (keysAndValues.size() % 2 != 0)
      throw new IllegalArgumentException(getName() + "() the list must hold alternating keys and values, got " + keysAndValues.size() + " elements");
    for (int i = 0; i < keysAndValues.size(); i += 2)
      put(map, keysAndValues.get(i), keysAndValues.get(i + 1));
    return map;
  }

  protected boolean requireBoolean(final Object arg) {
    if (!(arg instanceof Boolean flag))
      throw new IllegalArgumentException(getName() + "() fail must be a BOOLEAN");
    return flag;
  }

  /** The value of a key: a key that is present answers its value (null too), a missing one (or a null key) the default, or an error when there is no default and fail is set. */
  protected Object get(final Map<String, Object> map, final String key, final Object defaultValue, final boolean fail) {
    final boolean present = key != null && map.containsKey(key);
    if (fail && defaultValue == null && !present)
      throw new IllegalArgumentException(getName() + "() the key " + key + " is not one of the keys " + map.keySet());
    return present ? map.get(key) : defaultValue;
  }

  /** A key argument: null or a STRING; anything else is a type error, as in APOC where the key is declared STRING (a number is not read as its text). */
  protected String requireKey(final Object key) {
    if (key != null && !(key instanceof String))
      throw CypherFunctionHelper.typeMismatch(getName(), "a STRING key", key);
    return (String) key;
  }

  /** The keys of a list argument, each null or a STRING (see {@link #requireKey(Object)}): the null ones are skipped. */
  protected Set<String> keySet(final List<Object> keys) {
    final Set<String> names = new HashSet<>(keys.size());
    for (final Object key : keys)
      if (requireKey(key) != null)
        names.add((String) key);
    return names;
  }

  /** The map the function works on, when it has nothing to answer without one: a null is refused, as APOC does (issue #14101). */
  protected Map<String, Object> requireMap(final Object arg) {
    final Map<String, Object> map = asMap(arg);
    if (map == null)
      throw new InvalidArgumentException(getName() + "(): the map cannot be null");
    return map;
  }

  /** A list argument that may be null: a null stays null, anything else that is not a list is a type error. */
  protected List<Object> optionalList(final Object arg, final String name) {
    if (arg == null)
      return null;
    return requireList(arg, name);
  }
}
