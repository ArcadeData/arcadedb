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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexException;
import com.arcadedb.schema.Schema;

import java.util.List;

/**
 * Lookups of an index by name for a statement that can do without it (issue #15830). A concurrent {@code DROP INDEX} can take the
 * index away at any moment, also between {@link Schema#existsIndex} and {@link Schema#getIndexByName}, which throws a
 * {@link SchemaException} on a missing name: no retry of the statement recognizes that one, so the read would fail.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public final class SchemaIndexes {
  private SchemaIndexes() {
  }

  /** The index of that name, or null when the schema has none (any more). */
  public static Index findByName(final Schema schema, final String indexName) {
    // Asked first so that a name known to be missing, which a join may look up once per row, does not cost an exception
    if (!schema.existsIndex(indexName))
      return null;
    try {
      return schema.getIndexByName(indexName);
    } catch (final SchemaException e) {
      // dropped since the line above
      return null;
    }
  }

  /** The key columns of the index of that name, or null when the schema has none (any more). */
  public static List<String> findPropertyNames(final Schema schema, final String indexName) {
    final Index index = findByName(schema, indexName);
    return index != null ? propertyNamesOf(index) : null;
  }

  /** The key columns of an index, or null when it was dropped or rebuilt since it was looked up. */
  public static List<String> propertyNamesOf(final Index index) {
    try {
      return index.getPropertyNames();
    } catch (final IndexException e) {
      return null;
    }
  }
}
