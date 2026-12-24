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
package com.arcadedb.query.opencypher.procedures.merge;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.executor.CypherValues;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The property maps of {@code merge.node} and {@code merge.relationship}, brought to the values a Cypher {@code MERGE} would store for them
 * ({@link CypherValues#coerceAndValidatePropertyValue}): a Cypher temporal ({@code date()}, {@code datetime()}, ...) becomes the
 * {@code java.time} value the storage serializes - handed over as it is, it is dropped with a warning, so the node or relationship never
 * carries it and the next merge on it creates another one - and a map value is refused, as Neo4j and the Cypher write clauses refuse it.
 * What a {@code null} means depends on the map: it cannot identify anything, it is not stored by the create branch, and it removes the
 * property on the match branch (the {@code SET n += $onMatchProps} APOC runs).
 */
final class MergeProperties {
  private MergeProperties() {
  }

  /**
   * The identifying map as stored values; a null value is refused, as Neo4j refuses to merge on one (and a null never matches, so each call
   * would create another). A NaN, or a list holding a null, never matches either (issues #14825, #14963), and is refused the same way, as
   * the {@code MERGE} clause refuses it.
   */
  static Map<String, Object> identifying(final Map<String, Object> raw, final String procedure, final String entity) {
    if (raw == null)
      return null;
    final Map<String, Object> result = new LinkedHashMap<>(raw.size() * 2);
    for (final Map.Entry<String, Object> entry : raw.entrySet()) {
      final Object value = entry.getValue();
      if (value == null)
        throw new CommandSemanticException(procedure + "(): cannot merge a " + entity + " with a null value for the identifying property '" + entry.getKey() + "'");
      if (InlineProperties.isNaN(value))
        throw new CommandSemanticException(procedure + "(): cannot merge a " + entity + " with a NaN value for the identifying property '" + entry.getKey() + "'");
      if (InlineProperties.holdsNull(value))
        throw new CommandSemanticException(
            procedure + "(): cannot merge a " + entity + " with a value holding a null for the identifying property '" + entry.getKey() + "'");
      result.put(entry.getKey(), CypherValues.coerceAndValidatePropertyValue(value, entry.getKey(), null));
    }
    return result;
  }

  /** The map of the create branch as stored values; a null value is not stored. */
  static Map<String, Object> toCreate(final Map<String, Object> raw) {
    if (raw == null)
      return null;
    final Map<String, Object> result = new LinkedHashMap<>(raw.size() * 2);
    for (final Map.Entry<String, Object> entry : raw.entrySet())
      if (entry.getValue() != null)
        result.put(entry.getKey(), CypherValues.coerceAndValidatePropertyValue(entry.getValue(), entry.getKey(), null));
    return result;
  }

  /** The map of the match branch as stored values; a null value stays in it, it removes the property. */
  static Map<String, Object> toMatch(final Map<String, Object> raw) {
    if (raw == null)
      return null;
    final Map<String, Object> result = new LinkedHashMap<>(raw.size() * 2);
    for (final Map.Entry<String, Object> entry : raw.entrySet())
      result.put(entry.getKey(), CypherValues.coerceAndValidatePropertyValue(entry.getValue(), entry.getKey(), null));
    return result;
  }
}
