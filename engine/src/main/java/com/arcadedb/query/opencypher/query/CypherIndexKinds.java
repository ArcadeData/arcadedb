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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.index.Index;
import com.arcadedb.query.opencypher.ast.CypherDDLStatement.IndexKind;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.List;

/**
 * Remembers the kind of index a Cypher statement asked for, when the physical index cannot tell it
 * (issue #14107).
 * <p>
 * ArcadeDB holds one index per property set, so a {@code CREATE POINT INDEX} builds the same LSM_TREE a
 * {@code CREATE RANGE INDEX} builds: its geospatial index indexes the geo shapes of the SQL layer, whose
 * representation is not the map the Cypher {@code point()} builds. The kind the statement asked for is
 * therefore recorded on the type, under the name of the index, and persists with the schema as the
 * constraint registry does, so {@code SHOW INDEXES} reports a point index as one and
 * {@code SHOW POINT INDEXES} lists it.
 * </p>
 * <p>
 * Only the kinds the physical index cannot tell are recorded: a TEXT index over the full-text index that
 * backs it is told by its analyzer (#13472), a vector and a full-text index by their own metadata.
 * </p>
 * <p>
 * The record is kept under the name of the index, as the index declarations of
 * {@link CypherConstraintRegistry#recordIndexDeclaration} are (#13725), so it is read only while an index of
 * that name is on that type with the shape a point index has (a non-unique LSM_TREE over one property): an
 * index dropped by any path but Cypher {@code DROP INDEX} leaves the record behind, and a later index of the
 * same name must not inherit it. Such a record is removed by the next Cypher index creation on the type.
 * </p>
 */
final class CypherIndexKinds {
  static final String KEY_PREFIX = "cypher.indexkind.";

  private CypherIndexKinds() {
  }

  /**
   * Records the kind of the index the statement created, forgetting a kind recorded before it. A plain
   * range index is the default of the physical index, so nothing is recorded for it.
   *
   * @param type      the type the index belongs to
   * @param indexName the name of the index
   * @param kind      the kind the statement asked for
   */
  static void record(final DocumentType type, final String indexName, final IndexKind kind) {
    final String wanted = kind == IndexKind.POINT ? kind.name() : null;
    final Object current = type.getCustomValue(KEY_PREFIX + indexName);
    if (wanted == null ? current == null : current != null && wanted.equals(current.toString()))
      return;
    type.setCustomValue(KEY_PREFIX + indexName, wanted);
  }

  /**
   * The kind the index was created with, or null when the physical index tells it (a range, a vector or a
   * full-text one), when nothing was recorded, or when the record is not the index's (see the class comment).
   *
   * @param type      the type the index belongs to
   * @param indexName the name of the index
   */
  static IndexKind kindOf(final DocumentType type, final String indexName) {
    if (type == null)
      return null;
    final Object value = type.getCustomValue(KEY_PREFIX + indexName);
    // the plain lookup first: the schema is read only for the rare index that has a record
    if (value == null || !IndexKind.POINT.name().equals(value.toString()) || !isPointShaped(type, indexName))
      return null;
    return IndexKind.POINT;
  }

  /**
   * Whether the index is the one of the kind the statement asks for: the recorded kind when there is one,
   * the physical one otherwise.
   *
   * @param type      the type the index belongs to
   * @param indexName the name of the index
   * @param kind      the kind the statement asks for
   */
  static boolean isOfKind(final DocumentType type, final String indexName, final IndexKind kind) {
    final IndexKind recorded = kindOf(type, indexName);
    return recorded == null ? kind == IndexKind.RANGE : recorded == kind;
  }

  /**
   * Forgets the kind of a dropped index, on the type it was on (read before the drop): only the record of
   * that type is the dropped index's.
   *
   * @param schema    the schema
   * @param typeName  the type the index was on, or null for an unknown index
   * @param indexName the name of the index
   */
  static void forget(final Schema schema, final String typeName, final String indexName) {
    if (typeName != null && schema.existsType(typeName))
      record(schema.getType(typeName), indexName, null);
  }

  /** Removes the records of the type whose index no longer exists on it: they claim nothing and must not be revived. */
  static void clearStale(final DocumentType type) {
    List<String> stale = null;
    for (final String key : type.getCustomKeys())
      if (key.startsWith(KEY_PREFIX) && !CypherConstraintRegistry.isIndexOfType(type, key.substring(KEY_PREFIX.length()))) {
        if (stale == null)
          stale = new ArrayList<>();
        stale.add(key);
      }
    if (stale != null)
      for (final String key : stale)
        type.setCustomValue(key, null);
  }

  private static boolean isPointShaped(final DocumentType type, final String indexName) {
    if (!CypherConstraintRegistry.isIndexOfType(type, indexName))
      return false;
    final Index index = type.getSchema().getIndexByName(indexName);
    return index.getType() == Schema.INDEX_TYPE.LSM_TREE && !index.isUnique() && index.getPropertyNames().size() == 1;
  }
}
