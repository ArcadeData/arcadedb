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

import com.arcadedb.exception.SchemaException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONObject;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.logging.Level;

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
  /** The key of the user-supplied name in a definition, see {@link PendingIndexRebuild}. */
  private static final String TYPE_INDEX_NAME = "typeIndexName";

  private final Map<String, PendingIndexRebuild> byName     = new LinkedHashMap<>();
  /** The entries this version cannot read, by name, as they were: written back unchanged. */
  private final Map<String, Object>              unreadable        = new LinkedHashMap<>();
  /** Why each of {@link #unreadable} cannot be read, by name. */
  private final Map<String, String>              unreadableReasons = new LinkedHashMap<>();
  /**
   * The whole extension when its version is not {@link #VERSION}, or when its {@code indexes} is no object: nothing in it is read, and
   * it is written back unchanged.
   */
  private       JSONObject                       unknownVersion;
  /** Whether {@link #unknownVersion} is held for an {@code indexes} that is no object rather than for its version. */
  private       boolean                          malformed;

  private PendingIndexRebuilds() {
  }

  /**
   * The set the extension holds, empty when it is absent.
   * <p>
   * Nothing in it can make the read fail, as every truncate, index creation, rename and drop of a type reads it: an entry this
   * version cannot read (an index kind it does not know, a malformed definition) is kept as it is, so the next write puts it back
   * unchanged, and a set of another version, of a version that is no number, or whose {@code indexes} is no object, is not read at
   * all and refuses every addition, so it is never rewritten in a format it does not know. Nothing is logged here: {@link LocalSchema}
   * logs what {@link #unreadable()} and {@link #notReadReason()} answer once per load of the schema, as the set is read again at every
   * use.
   */
  static PendingIndexRebuilds fromExtension(final JSONObject extension) {
    final PendingIndexRebuilds set = new PendingIndexRebuilds();
    if (extension == null)
      return set;
    if (!isKnownVersion(extension)) {
      set.unknownVersion = extension.copy();
      return set;
    }
    final Object held = extension.get(INDEXES, null);
    if (held != null && !(held instanceof JSONObject)) {
      set.unknownVersion = extension.copy();
      set.malformed = true;
      return set;
    }
    final JSONObject indexes = (JSONObject) held;
    if (indexes != null)
      for (final String name : indexes.keySet()) {
        final Object entry = indexes.get(name);
        try {
          set.byName.put(name, PendingIndexRebuild.fromJSON(name, (JSONObject) entry));
        } catch (final RuntimeException e) {
          set.unreadable.put(name, entry);
          set.unreadableReasons.put(name, e.toString());
        }
      }
    return set;
  }

  /** Whether the set is of {@link #VERSION}: absent counts as it, anything else (another number, no number) does not. */
  private static boolean isKnownVersion(final JSONObject extension) {
    if (!extension.has(VERSION_KEY))
      return true;
    try {
      return extension.getInt(VERSION_KEY) == VERSION;
    } catch (final RuntimeException e) {
      return false;
    }
  }

  /** The extension that holds this set, or null when it is empty: the extension is then removed. */
  JSONObject toExtension() {
    if (unknownVersion != null)
      return unknownVersion.copy();
    if (byName.isEmpty() && unreadable.isEmpty())
      return null;
    final JSONObject indexes = new JSONObject();
    for (final Map.Entry<String, Object> entry : unreadable.entrySet())
      indexes.put(entry.getKey(), entry.getValue());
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
    if (unknownVersion != null)
      throw new SchemaException("The definitions of the indexes a truncate dropped are " + notReadReason() + ", which this version cannot "
          + "write: no index of the database can be dropped to be created again until the database is opened by a version that reads them, "
          + "or the extension '" + LocalSchema.PENDING_INDEX_REBUILD + "' is repaired");
    unreadable.remove(definition.name());
    unreadableReasons.remove(definition.name());
    byName.put(definition.name(), definition);
  }

  /** Removes what is held under {@code indexName}, a definition or an entry this version cannot read. */
  boolean remove(final String indexName) {
    unreadableReasons.remove(indexName);
    // an unreadable entry can be a JSON null: its presence, not the value removed, says whether there was one
    if (unreadable.containsKey(indexName)) {
      unreadable.remove(indexName);
      return true;
    }
    return byName.remove(indexName) != null;
  }

  /** Whether anything is held under {@code indexName}, a definition or an entry this version cannot read. */
  boolean holds(final String indexName) {
    return byName.containsKey(indexName) || unreadable.containsKey(indexName);
  }

  /** The names of everything held, the definitions and the entries this version cannot read. */
  List<String> names() {
    final List<String> names = new ArrayList<>(byName.keySet());
    names.addAll(unreadable.keySet());
    return names;
  }

  /** Why each entry this version cannot read cannot be read, by name. */
  Map<String, String> unreadable() {
    return Collections.unmodifiableMap(unreadableReasons);
  }

  /** The version of the set when this version does not read it, as written, or null. */
  String unknownVersion() {
    return unknownVersion != null ? String.valueOf(unknownVersion.get(VERSION_KEY, null)) : null;
  }

  /** Why this version does not read the set, as a phrase ("of version '2', ..."), or null when it reads it. */
  String notReadReason() {
    if (unknownVersion == null)
      return null;
    return malformed ? "malformed (their 'indexes' is no object)" : "of version '" + unknownVersion() + "', not " + VERSION;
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
   * Removes the definitions a created index replaces, those {@code replacedBy} accepts: the caller asks the type which index of the
   * definition's family it holds on the definition's properties, the one authority on families (a type holds one index per family on a
   * set of properties), so an index of another family on those properties leaves the definition, even under its name.
   */
  boolean removeReplacedBy(final Predicate<PendingIndexRebuild> replacedBy) {
    return byName.values().removeIf(replacedBy);
  }

  /** Removes the definitions of the type that answers to any of {@code typeNames}. */
  boolean removeType(final Collection<String> typeNames) {
    return byName.values().removeIf(definition -> typeNames.contains(definition.typeName()));
  }

  /**
   * Moves the definitions of {@code oldName} to {@code newName}. An index whose name was derived from the type ({@code Type[p,...]})
   * takes the name the new type derives, as the live index does; a manual name stays.
   * <p>
   * When the derived name is already the key of another definition (a manual name that happens to be it), neither is overwritten: the
   * moved one keeps the name it had, as a manual name, so both are still created, and a WARNING names both.
   */
  boolean renameType(final String oldName, final String newName) {
    final List<PendingIndexRebuild> moving = new ArrayList<>();
    for (final PendingIndexRebuild definition : byName.values())
      if (definition.typeName().equals(oldName))
        moving.add(definition);
    if (moving.isEmpty())
      return false;

    // every moving one leaves its key before any is put back, so a derived name is compared with the keys of the definitions that do
    // not move, with those of the moved ones already put back, and with the manual names of the moving ones, which they keep whichever
    // is put back first
    final Set<String> manualNames = new HashSet<>();
    for (final PendingIndexRebuild definition : moving) {
      byName.remove(definition.name());
      if (!definition.name().equals(LocalDocumentType.defaultIndexName(oldName, definition.propertyNames(), definition.indexType())))
        manualNames.add(definition.name());
    }
    for (final PendingIndexRebuild definition : moving) {
      final JSONObject moved = definition.withTypeName(newName).toJSON();
      final String derivedBefore = LocalDocumentType.defaultIndexName(oldName, definition.propertyNames(), definition.indexType());
      String name = definition.name();
      if (name.equals(derivedBefore)) {
        final String derivedAfter = LocalDocumentType.defaultIndexName(newName, definition.propertyNames(), definition.indexType());
        if (byName.containsKey(derivedAfter) || unreadable.containsKey(derivedAfter) || manualNames.contains(derivedAfter)) {
          LogManager.instance().log(this, Level.WARNING,
              "The index '%s' that waits to be created again after a truncate keeps its name after the rename of type '%s' to '%s': "
                  + "the name the new type derives, '%s', is the one of another index that waits too", name, oldName, newName,
              derivedAfter);
          moved.put(TYPE_INDEX_NAME, name);
        } else
          name = derivedAfter;
      }
      byName.put(name, PendingIndexRebuild.fromJSON(name, moved));
    }
    return true;
  }
}
