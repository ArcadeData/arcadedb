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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.query.opencypher.traversal.TraversalPath;

import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Compares the rows of the legacy and the optimizer path of one openCypher query (#15724). Values are normalized first: a record
 * is its RID (two paths load two objects of one record), a path the RIDs of its elements, an array the list of its elements, every
 * Cypher INTEGER a Long and every FLOAT a Double, recursively through lists and maps.
 */
final class RowComparison {
  private static final int                            SHOWN  = 5;
  private static final Function<Identifiable, Object> BY_RID = record -> record.getIdentity().toString();

  private RowComparison() {
  }

  static Outcome compare(final List<Map<String, Object>> legacy, final List<Map<String, Object>> optimized, final boolean ordered,
      final boolean countOnly) {
    return compare(legacy, optimized, ordered, countOnly, true);
  }

  /**
   * @param listsOrdered whether a list value compares element by element: without an ORDER BY in the statement, a list built from
   *                     the rows ({@code collect()}) holds them in whichever order a path met them, so it compares as a multiset
   */
  static Outcome compare(final List<Map<String, Object>> legacy, final List<Map<String, Object>> optimized, final boolean ordered,
      final boolean countOnly, final boolean listsOrdered) {
    return compare(legacy, optimized, ordered, countOnly, listsOrdered, BY_RID, BY_RID);
  }

  /**
   * @param legacyIdentity    what stands for a record of the legacy rows: two records are the same when theirs are equal. The record
   *                          ID, unless the two paths ran on databases of their own
   * @param optimizedIdentity the same for the rows of the optimizer
   */
  static Outcome compare(final List<Map<String, Object>> legacy, final List<Map<String, Object>> optimized, final boolean ordered,
      final boolean countOnly, final boolean listsOrdered, final Function<Identifiable, Object> legacyIdentity,
      final Function<Identifiable, Object> optimizedIdentity) {
    final List<Object> legacyRows = normalizeRows(legacy, listsOrdered, legacyIdentity);
    final List<Object> optimizedRows = normalizeRows(optimized, listsOrdered, optimizedIdentity);

    if (countOnly) {
      if (legacyRows.size() != optimizedRows.size())
        return new Outcome(Verdict.MISMATCH, "row counts differ: legacy " + legacyRows.size() + ", optimizer " + optimizedRows.size());
      return sameMultiset(legacyRows, optimizedRows) ? agree() : new Outcome(Verdict.COUNT_ONLY, legacyRows.size() + " rows each");
    }

    if (!sameMultiset(legacyRows, optimizedRows))
      return new Outcome(Verdict.MISMATCH, describe(legacyRows, optimizedRows));
    if (ordered && !legacyRows.equals(optimizedRows))
      return new Outcome(Verdict.ORDER_ONLY, describe(legacyRows, optimizedRows));
    return agree();
  }

  private static Outcome agree() {
    return new Outcome(Verdict.AGREE, "");
  }

  static boolean sameMultiset(final List<Object> a, final List<Object> b) {
    if (a.size() != b.size())
      return false;
    final Map<Object, Integer> counts = new HashMap<>();
    for (final Object row : a)
      counts.merge(row, 1, Integer::sum);
    for (final Object row : b) {
      final Integer count = counts.get(row);
      if (count == null)
        return false;
      if (count == 1)
        counts.remove(row);
      else
        counts.put(row, count - 1);
    }
    return counts.isEmpty();
  }

  private static String describe(final List<Object> legacy, final List<Object> optimized) {
    return "legacy " + legacy.size() + " rows " + head(legacy) + ", optimizer " + optimized.size() + " rows " + head(optimized);
  }

  private static List<Object> head(final List<Object> rows) {
    return rows.size() <= SHOWN ? rows : rows.subList(0, SHOWN);
  }

  private static List<Object> normalizeRows(final List<Map<String, Object>> rows, final boolean listsOrdered,
      final Function<Identifiable, Object> identity) {
    final List<Object> normalized = new ArrayList<>(rows.size());
    for (final Map<String, Object> row : rows)
      normalized.add(normalize(row, listsOrdered, identity));
    return normalized;
  }

  static Object normalize(final Object value) {
    return normalize(value, true, BY_RID);
  }

  private static Object normalize(final Object value, final boolean listsOrdered, final Function<Identifiable, Object> identity) {
    if (value == null)
      return null;
    // An embedded document has no RID: it is its content
    if (value instanceof Document document && document.getIdentity() == null)
      return normalize(document.toMap(false), listsOrdered, identity);
    if (value instanceof Identifiable identifiable)
      return identity.apply(identifiable);
    if (value instanceof ReturnedRecord returned)
      return List.of(identity.apply(returned.rid()), returned.content());
    if (value instanceof ReturnedPath path)
      return new ReturnedPath((List<?>) normalize(path.elements(), true, identity));
    if (value instanceof TraversalPath path) {
      final List<Object> elements = new ArrayList<>(path.getVertices());
      elements.addAll(path.getEdges());
      return new ReturnedPath((List<?>) normalize(elements, true, identity));
    }
    if (value instanceof Map<?, ?> map) {
      final Map<Object, Object> normalized = new HashMap<>();
      for (final Map.Entry<?, ?> entry : map.entrySet())
        normalized.put(entry.getKey(), normalize(entry.getValue(), listsOrdered, identity));
      return normalized;
    }
    if (value instanceof Collection<?> collection) {
      if (!listsOrdered) {
        final Map<Object, Integer> counts = new HashMap<>();
        for (final Object element : collection)
          counts.merge(normalize(element, false, identity), 1, Integer::sum);
        return new Bag(counts);
      }
      final List<Object> normalized = new ArrayList<>(collection.size());
      for (final Object element : collection)
        normalized.add(normalize(element, true, identity));
      return normalized;
    }
    if (value.getClass().isArray()) {
      final int length = Array.getLength(value);
      final List<Object> normalized = new ArrayList<>(length);
      for (int i = 0; i < length; i++)
        normalized.add(normalize(Array.get(value, i), listsOrdered, identity));
      return normalized;
    }
    if (value instanceof Byte || value instanceof Short || value instanceof Integer)
      return ((Number) value).longValue();
    if (value instanceof Float f)
      return f.doubleValue();
    return value;
  }

  /**
   * A row as it is read, to be compared later: a record in it, also in a list, a map or a path, becomes a {@link ReturnedRecord}, so
   * that a later write to the record does not change the row.
   */
  @SuppressWarnings("unchecked")
  static Map<String, Object> asRead(final Map<String, Object> row) {
    return (Map<String, Object>) normalize(row, true,
        record -> new ReturnedRecord(record.getIdentity(), GraphSnapshot.content(record)));
  }

  /** A record of a row, with the type and properties the row shows. */
  private record ReturnedRecord(RID rid, Object content) {
  }

  /** The nodes, then the relationships of a path of a row, whose order counts in every statement. */
  private record ReturnedPath(List<?> elements) {
  }

  /** A list compared without its order: each element with the number of times it occurs. */
  private record Bag(Map<Object, Integer> counts) {
  }
}
