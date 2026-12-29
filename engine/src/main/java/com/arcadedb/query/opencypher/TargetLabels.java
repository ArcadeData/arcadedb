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
package com.arcadedb.query.opencypher;

import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;

import java.util.List;

/**
 * The labels a node reached by expansion must carry one of, {@code B|C} in {@code (a)-[:R]->(b:B|C)} (#15731). An operator that
 * accepts any vertex holds null instead.
 * <p>
 * What carrying a label means is decided by {@link Labels}: a subtype carries the labels of its supertypes, and an alternative that
 * names no type of the schema matches nothing without rejecting the others. Immutable, so a cached plan can share it.
 */
public final class TargetLabels {
  private final List<String> alternatives;
  // The only label, or null when there are several: the common case, tested per row without walking the list
  private final String       single;

  private TargetLabels(final List<String> alternatives) {
    this.alternatives = alternatives;
    this.single = alternatives.size() == 1 ? alternatives.getFirst() : null;
  }

  /** The test for a vertex that carries at least one of {@code alternatives}, or null, any vertex, when there are none. */
  public static TargetLabels of(final List<String> alternatives) {
    return alternatives == null || alternatives.isEmpty() ? null : new TargetLabels(List.copyOf(alternatives));
  }

  /** The labels, one of which the vertex must carry. */
  public List<String> alternatives() {
    return alternatives;
  }

  public boolean matches(final Vertex vertex) {
    return single != null ? Labels.hasLabel(vertex, single) : Labels.matches(vertex, alternatives, true);
  }

  /** The same test on the type of a vertex that is not loaded. False for a null type. */
  public boolean matches(final DocumentType type) {
    if (single != null)
      return type != null && type.instanceOf(single);
    return Labels.matches(type, alternatives, true);
  }

  /** The buckets of every vertex type that matches, each once, for a test on bucket ids. Empty when no type matches. */
  public int[] bucketIds(final Schema schema) {
    // The list holds every matching subtype on its own, so the buckets are read without the ones of the subtypes
    return Labels.matchingVertexTypes(schema, alternatives, true).stream()
        .flatMap(type -> type.getBucketIds(false).stream())
        .mapToInt(Integer::intValue)
        .toArray();
  }

  @Override
  public String toString() {
    return String.join("|", alternatives);
  }
}
