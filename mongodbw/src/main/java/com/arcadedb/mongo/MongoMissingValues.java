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
package com.arcadedb.mongo;

import de.bwaldvogel.mongo.backend.Missing;
import de.bwaldvogel.mongo.bson.Document;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * The library's aggregation expressions answer {@link Missing} for a field a document has not, and the encoder of a reply cannot write
 * it: the reply failed with "Unexpected missing value" and the connection was closed ({@code {$project: {w: ['$t']}}} over a
 * document without {@code t}). mongod answers a null for an array element that is missing and leaves a missing field out of its document.
 */
final class MongoMissingValues {
  private MongoMissingValues() {
  }

  /** The document as it is answered: the same instance when it holds no missing value. */
  static Document withoutMissing(final Document document) {
    return holdsMissing(document) ? (Document) cleaned(document) : document;
  }

  private static boolean holdsMissing(final Object value) {
    if (value instanceof Missing)
      return true;
    if (value instanceof Document document) {
      for (final Object member : document.values())
        if (holdsMissing(member))
          return true;
    } else if (value instanceof Collection<?> collection)
      for (final Object element : collection)
        if (holdsMissing(element))
          return true;
    return false;
  }

  private static Object cleaned(final Object value) {
    if (value instanceof Document document) {
      final Document copy = new Document();
      for (final Map.Entry<String, Object> entry : document.entrySet())
        if (!(entry.getValue() instanceof Missing))
          copy.put(entry.getKey(), cleaned(entry.getValue()));
      return copy;
    }
    if (value instanceof Collection<?> collection) {
      // a set the library builds ($setUnion) is an array of the reply as well
      final List<Object> copy = new ArrayList<>(collection.size());
      for (final Object element : collection)
        copy.add(element instanceof Missing ? null : cleaned(element));
      return copy;
    }
    return value;
  }
}
