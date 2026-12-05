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

import com.arcadedb.query.opencypher.ast.CypherDDLStatement.IndexKind;
import com.arcadedb.schema.DocumentType;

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
    final String wanted = kind == null || kind == IndexKind.RANGE ? null : kind.name();
    final Object current = type.getCustomValue(KEY_PREFIX + indexName);
    if (wanted == null ? current == null : current != null && wanted.equals(current.toString()))
      return;
    type.setCustomValue(KEY_PREFIX + indexName, wanted);
  }

  /**
   * The kind the index was created with, or null when the physical index tells it (a range, a vector or a
   * full-text one) or when nothing was recorded.
   *
   * @param type      the type the index belongs to
   * @param indexName the name of the index
   */
  static IndexKind kindOf(final DocumentType type, final String indexName) {
    final Object value = type.getCustomValue(KEY_PREFIX + indexName);
    if (value == null)
      return null;
    try {
      return IndexKind.valueOf(value.toString());
    } catch (final IllegalArgumentException e) {
      return null;
    }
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
}
