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

import de.bwaldvogel.mongo.backend.Constants;
import de.bwaldvogel.mongo.backend.Missing;
import de.bwaldvogel.mongo.backend.aggregation.Expression;
import de.bwaldvogel.mongo.backend.aggregation.accumulator.Accumulator;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerError;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * The {@code $group} and {@code $bucket} stages of an aggregation, their keys told apart by {@link MongoQueryMatcher#compareValues} as
 * {@code mongod} does (issue #15638): an array is compared whole, numbers by value whatever their type, and null and a missing value are
 * one key. The library's own stages compare with the comparator of its sort, which takes an array for its smallest element: {@code [2, 9]}
 * was counted in the group of {@code 2}. The expressions and the accumulators are the library's.
 * <p>
 * The documents are read one at a time and not held: what is kept is one set of accumulators per key.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class MongoGroupStage {
  private final Object                             keyExpression;
  private final UnaryOperator<Object>              groupOf;
  private final Collection<Supplier<Accumulator>> accumulators;

  private MongoGroupStage(final Object keyExpression, final UnaryOperator<Object> groupOf, final Document accumulators) {
    this.keyExpression = keyExpression;
    this.groupOf = groupOf;
    this.accumulators = Accumulator.parse(accumulators).values();
  }

  /**
   * @param specification of a {@code $group} the library has parsed, which refuses a malformed one
   */
  static MongoGroupStage ofGroup(final Document specification) {
    return new MongoGroupStage(specification.get(Constants.ID_FIELD), UnaryOperator.identity(), specification);
  }

  /**
   * @param specification of a {@code $bucket} the library has parsed, which refuses a malformed one
   */
  static MongoGroupStage ofBucket(final Document specification) {
    final List<?> boundaries = (List<?>) specification.get("boundaries");
    final Object defaultBucket = specification.getOrMissing("default");
    final Document output = specification.get("output") instanceof Document document ?
        document :
        new Document("count", new Document("$sum", 1));
    return new MongoGroupStage(specification.get("groupBy"), value -> bucketOf(value, boundaries, defaultBucket), output);
  }

  /** The lower boundary of the bucket {@code value} is in, or the default one for a value outside the boundaries. */
  private static Object bucketOf(final Object value, final List<?> boundaries, final Object defaultBucket) {
    if (MongoQueryMatcher.compareValues(value, boundaries.getFirst()) >= 0)
      for (int i = 1; i < boundaries.size(); i++)
        if (MongoQueryMatcher.compareValues(value, boundaries.get(i)) < 0)
          return boundaries.get(i - 1);
    if (defaultBucket instanceof Missing)
      throw new MongoServerError(40066, "$switch could not find a matching branch for an input, and no default was specified.");
    return defaultBucket;
  }

  /**
   * The groups of the documents of {@code stream}, in the order of their keys. The stream is read here, to its end.
   */
  Stream<Document> apply(final Stream<Document> stream) {
    final Map<Object, Accumulator[]> groups = new TreeMap<>(MongoQueryMatcher::compareValues);
    stream.forEachOrdered(document -> {
      final Object value = Expression.evaluateDocument(keyExpression, document);
      final Object key = groupOf.apply(value instanceof Missing ? null : value);
      for (final Accumulator accumulator : groups.computeIfAbsent(key, k -> newAccumulators()))
        accumulator.aggregate(Expression.evaluateDocument(accumulator.getExpression(), document));
    });

    final List<Document> result = new ArrayList<>(groups.size());
    for (final Map.Entry<Object, Accumulator[]> group : groups.entrySet()) {
      final Document answer = new Document(Constants.ID_FIELD, group.getKey());
      for (final Accumulator accumulator : group.getValue())
        answer.put(accumulator.getField(), accumulator.getResult());
      result.add(answer);
    }
    return result.stream();
  }

  private Accumulator[] newAccumulators() {
    final Accumulator[] created = new Accumulator[accumulators.size()];
    int i = 0;
    for (final Supplier<Accumulator> accumulator : accumulators)
      created[i++] = accumulator.get();
    return created;
  }
}
