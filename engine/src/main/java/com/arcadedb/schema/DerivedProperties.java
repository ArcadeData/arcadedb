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

import com.arcadedb.database.MutableDocument;

/**
 * Internal API, do not use as an end user. The properties of the records of a type that a module computes from the others (issue
 * #12592), such as the keys the MongoDB protocol builds its unique indexes on. The engine calls it for every create and every update
 * of a record of the type, whatever wrote it (SQL, openCypher, Gremlin, an import, the Java API), once the before listeners and the
 * triggers have run, so the computed properties are the ones of the content that is stored.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@FunctionalInterface
public interface DerivedProperties {
  /** Sets the derived properties of a record that is about to be stored. An exception refuses the write. */
  void apply(MutableDocument record);

  /**
   * Whether an index on {@code property} is on a derived one, which the records saved before the index was there do not hold: a
   * transaction that saved some and commits after the index is built is refused, to be retried.
   */
  default boolean derives(final String property) {
    return true;
  }

  /**
   * Tells which types have derived properties. Set once on a schema ({@link LocalSchema#setDerivedPropertiesProvider}), it is asked
   * again for a type only after the types or the indexes of the schema change, however they changed: a DDL of this node, a schema an
   * HA leader replicated, a reload.
   */
  @FunctionalInterface
  interface Provider {
    /** The derived properties of the records of {@code type}, or {@code null} when it has none: its writes then cost nothing more. */
    DerivedProperties of(DocumentType type);
  }
}
