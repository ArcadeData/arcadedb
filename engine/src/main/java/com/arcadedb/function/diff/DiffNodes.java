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
package com.arcadedb.function.diff;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.DeletedEntityMarker;
import com.arcadedb.query.sql.executor.CommandContext;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * diff.nodes(left, right) - The properties of two nodes compared: {@code leftOnly}, {@code rightOnly}, {@code inCommon} (the same value on both)
 * and {@code different} ({@code {left, right}} for each property both have with another value), as APOC answers.
 */
public class DiffNodes implements StatelessFunction {
  @Override
  public String getName() {
    return "diff.nodes";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Compare the properties of two nodes: leftOnly, rightOnly, inCommon and different";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final Map<String, Object> left = properties(args[0]);
    final Map<String, Object> right = properties(args[1]);
    final Map<String, Object> leftOnly = new HashMap<>();
    final Map<String, Object> rightOnly = new HashMap<>();
    final Map<String, Object> inCommon = new HashMap<>();
    final Map<String, Object> different = new HashMap<>();
    for (final Map.Entry<String, Object> entry : left.entrySet()) {
      if (!right.containsKey(entry.getKey()))
        leftOnly.put(entry.getKey(), entry.getValue());
      else if (Objects.deepEquals(entry.getValue(), right.get(entry.getKey())))
        inCommon.put(entry.getKey(), entry.getValue());
      else {
        final Map<String, Object> pair = new HashMap<>();
        pair.put("left", entry.getValue());
        pair.put("right", right.get(entry.getKey()));
        different.put(entry.getKey(), pair);
      }
    }
    for (final Map.Entry<String, Object> entry : right.entrySet())
      if (!left.containsKey(entry.getKey()))
        rightOnly.put(entry.getKey(), entry.getValue());
    final Map<String, Object> result = new HashMap<>();
    result.put("leftOnly", leftOnly);
    result.put("inCommon", inCommon);
    result.put("different", different);
    result.put("rightOnly", rightOnly);
    return result;
  }

  private static Map<String, Object> properties(final Object node) {
    DeletedEntityMarker.checkNotDeleted(node);
    if (!(node instanceof Vertex vertex))
      throw new InvalidArgumentException("diff.nodes() takes two nodes");
    final Map<String, Object> properties = new HashMap<>();
    for (final Map.Entry<String, Object> entry : vertex.propertiesAsMap().entrySet())
      properties.put(entry.getKey(), cypherValue(entry.getValue()));
    return properties;
  }

  /**
   * The value as Cypher reads it, at any depth, which is what is compared and answered: an integer of any stored width is a Long, and a
   * list is a list whether it is stored as one or as a packed array, which {@code equals} would compare by identity.
   */
  private static Object cypherValue(final Object value) {
    return switch (value) {
      case Integer i -> (long) i;
      case Short s -> (long) s;
      case Byte b -> (long) b;
      case Collection<?> collection -> {
        final List<Object> list = new ArrayList<>(collection.size());
        for (final Object item : collection)
          list.add(cypherValue(item));
        yield list;
      }
      case Map<?, ?> map -> {
        final Map<Object, Object> copy = new LinkedHashMap<>();
        for (final Map.Entry<?, ?> entry : map.entrySet())
          copy.put(entry.getKey(), cypherValue(entry.getValue()));
        yield copy;
      }
      case null -> null;
      default -> {
        // a byte[] is one binary value, not a list
        if (!value.getClass().isArray() || value instanceof byte[])
          yield value;
        final int length = Array.getLength(value);
        final List<Object> list = new ArrayList<>(length);
        for (int i = 0; i < length; i++)
          list.add(cypherValue(Array.get(value, i)));
        yield list;
      }
    };
  }
}
