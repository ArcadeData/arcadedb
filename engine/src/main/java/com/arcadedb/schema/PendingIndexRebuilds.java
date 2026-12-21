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

import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The index definitions a truncate keeps while their indexes are gone (issue #14339), as the schema extension
 * {@link LocalSchema#PENDING_INDEX_REBUILD} holds them: {@code {"version":1,"indexes":{"<index name>":{...}}}}, absent when empty.
 * <p>
 * A working copy: read from the extension, changed, and written back by {@link LocalSchema}, inside the schema frame of the change,
 * so the set is published by the same save as the change that moves it. Not thread safe.
 */
final class PendingIndexRebuilds {
  static final int VERSION = 1;

  private static final String VERSION_KEY = "version";
  private static final String INDEXES     = "indexes";

  private final Map<String, PendingIndexRebuild> byName = new LinkedHashMap<>();

  private PendingIndexRebuilds() {
  }

  /** The set the extension holds, empty when it is absent. */
  static PendingIndexRebuilds fromExtension(final JSONObject extension) {
    final PendingIndexRebuilds set = new PendingIndexRebuilds();
    if (extension == null)
      return set;
    final JSONObject indexes = extension.getJSONObject(INDEXES, null);
    if (indexes != null)
      for (final String name : indexes.keySet())
        set.byName.put(name, PendingIndexRebuild.fromJSON(name, indexes.getJSONObject(name)));
    return set;
  }

  /** The extension that holds this set, or null when it is empty: the extension is then removed. */
  JSONObject toExtension() {
    if (byName.isEmpty())
      return null;
    final JSONObject indexes = new JSONObject();
    for (final PendingIndexRebuild definition : byName.values())
      indexes.put(definition.name(), definition.toJSON());
    final JSONObject extension = new JSONObject();
    extension.put(VERSION_KEY, VERSION);
    extension.put(INDEXES, indexes);
    return extension;
  }

  List<PendingIndexRebuild> list() {
    return List.copyOf(byName.values());
  }

  PendingIndexRebuild get(final String indexName) {
    return byName.get(indexName);
  }

  void add(final PendingIndexRebuild definition) {
    byName.put(definition.name(), definition);
  }

  boolean remove(final String indexName) {
    return byName.remove(indexName) != null;
  }

  /** Marks the definition of {@code indexName} as failed, if it is still held. */
  boolean markFailed(final String indexName, final String reason) {
    final PendingIndexRebuild definition = byName.get(indexName);
    if (definition == null)
      return false;
    byName.put(indexName, definition.withFailure(reason));
    return true;
  }

  /**
   * Removes the definitions a created index replaces: the one of the same family on the same properties of the same type, whatever
   * its name, which is the index the definition creates too. An index of another family on those properties is another index and
   * leaves it, even under the name of the definition (a FULL_TEXT index takes the derived name a dropped key index left free).
   */
  boolean removeReplacedBy(final String typeName, final List<String> propertyNames, final Schema.INDEX_TYPE indexType) {
    return byName.values().removeIf(definition -> definition.typeName().equals(typeName) && definition.propertyNames().equals(propertyNames)
        && familyOf(definition.indexType()) == familyOf(indexType));
  }

  /** Removes the definitions of the type that answers to any of {@code typeNames}. */
  boolean removeType(final Collection<String> typeNames) {
    return byName.values().removeIf(definition -> typeNames.contains(definition.typeName()));
  }

  /**
   * Moves the definitions of {@code oldName} to {@code newName}. An index whose name was derived from the type ({@code Type[p,...]})
   * takes the name the new type derives, as the live index does; a manual name stays.
   */
  boolean renameType(final String oldName, final String newName) {
    final List<PendingIndexRebuild> all = new ArrayList<>(byName.values());
    boolean changed = false;
    byName.clear();
    for (final PendingIndexRebuild definition : all) {
      if (!definition.typeName().equals(oldName)) {
        byName.put(definition.name(), definition);
        continue;
      }
      changed = true;
      final PendingIndexRebuild moved = definition.withTypeName(newName);
      final String derivedBefore = LocalDocumentType.defaultIndexName(oldName, definition.propertyNames(), definition.indexType());
      final String name = definition.name().equals(derivedBefore) ?
          LocalDocumentType.defaultIndexName(newName, definition.propertyNames(), definition.indexType()) :
          definition.name();
      byName.put(name, PendingIndexRebuild.fromJSON(name, moved.toJSON()));
    }
    return changed;
  }

  /**
   * The family of an index kind, as a type holds at most one index per family on a set of properties: a COLUMNAR one, a FULL_TEXT
   * one, and a key index of any other kind.
   */
  static int familyOf(final Schema.INDEX_TYPE indexType) {
    return switch (indexType) {
      case COLUMNAR -> 2;
      case FULL_TEXT -> 1;
      default -> 0;
    };
  }
}
