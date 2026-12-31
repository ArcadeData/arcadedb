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
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.Schema;

import java.util.Collection;
import java.util.List;

/**
 * Whether the current thread is planning, running or reading a row of the LAST attempt of a read-only openCypher statement whose
 * index kept going away under it (issue #15397, the openCypher counterpart of {@code SelectExecutionPlanner.withoutKeyIndexes()}
 * for SQL, issue #9615). That attempt reads the labels it targets without their key indexes (LSM_TREE, HASH): a label scan
 * filtered by the predicate answers exactly what such an index would, and a concurrent DDL cannot take it away, so the statement
 * answers, slower, instead of failing after its last attempt while a DDL keeps dropping and creating its index.
 * <p>
 * A FULL_TEXT, TEXT, geospatial or vector index stays usable: what it answers (tokens, trigrams, a shape, a similarity) means
 * something else on a scan, and a procedure that names one has no other way to answer.
 * <p>
 * A scope of the thread, entered around the planning of the attempt and around every read of its rows, rather than a flag handed
 * to each planner: openCypher picks its indexes in the cost-based optimizer, in the step builder, in the aggregation shortcuts and
 * also while the rows are read (a node step, a pattern comprehension, a nested statement), and all of them run on the thread that
 * plans or reads the statement. The workers of a parallel scan pick no index. An openCypher statement run while the scope is active
 * (a subquery, a procedure that runs a query) is a part of the attempt and reads without the key indexes too, and its plan is never
 * cached. A statement of another language plans as it always does, with its own retry.
 * <p>
 * A counter, not a flag, so a nested statement that leaves the scope does not clear it for the outer one. Every {@link #enter()}
 * is paired with an {@link #exit()} in a {@code finally}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class WithoutKeyIndexes {
  private static final ThreadLocal<int[]> ACTIVE = ThreadLocal.withInitial(() -> new int[1]);

  private WithoutKeyIndexes() {
  }

  /** Whether this thread plans or reads a statement that must not read a key index. */
  public static boolean isActive() {
    return ACTIVE.get()[0] > 0;
  }

  public static void enter() {
    ++ACTIVE.get()[0];
  }

  public static void exit() {
    --ACTIVE.get()[0];
  }

  /** Whether {@code index} is a key index (LSM_TREE, HASH) and this thread must not read one. */
  public static boolean isWithheld(final Index index) {
    return index != null && isActive() && isKeyIndex(index);
  }

  /**
   * The indexes of {@code indexes} a query can use, see {@link TypeIndex#filterReadyForQueries}, without the key indexes while this
   * thread must not read one.
   */
  public static List<TypeIndex> filterReadyForQueries(final Collection<TypeIndex> indexes) {
    final List<TypeIndex> ready = TypeIndex.filterReadyForQueries(indexes);
    if (isActive())
      ready.removeIf(WithoutKeyIndexes::isKeyIndex);
    return ready;
  }

  /**
   * {@link TypeIndex#getPropertyNamesIfExactKeyLookup()}, null while this thread must not read a key index: every index that answers
   * an exact key lookup is one.
   */
  public static List<String> keyPropertiesOf(final TypeIndex index) {
    return isActive() ? null : index.getPropertyNamesIfExactKeyLookup();
  }

  /** Whether a label scan filtered by the predicate answers exactly what {@code index} does. */
  private static boolean isKeyIndex(final Index index) {
    try {
      final Schema.INDEX_TYPE type = index.getType();
      return type != null && type.isExactKeyLookup();
    } catch (final IndexException e) {
      // Gone meanwhile: no candidate either way
      return true;
    }
  }
}
