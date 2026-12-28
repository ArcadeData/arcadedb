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

import com.arcadedb.query.sql.executor.OperationHeapLimit;
import de.bwaldvogel.mongo.backend.Constants;
import de.bwaldvogel.mongo.backend.Missing;
import de.bwaldvogel.mongo.backend.aggregation.accumulator.Accumulator;
import de.bwaldvogel.mongo.backend.aggregation.accumulator.AddToSetAccumulator;
import de.bwaldvogel.mongo.backend.aggregation.accumulator.PushAccumulator;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerError;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * The {@code $group} and {@code $bucket} stages of an aggregation, their keys told apart by {@link MongoQueryMatcher#compareValues} as
 * {@code mongod} does (issue #15638): an array is compared whole, numbers by value whatever their type, and null and a missing value are
 * one key. The library's own stages compare with the comparator of its sort, which takes an array for its smallest element: {@code [2, 9]}
 * was counted in the group of {@code 2}. The accumulators are the library's, and so are the operators of the expressions: the key
 * and the operand of each accumulator are evaluated once, as a {@link MongoExpression} is (issue #15687), where the library evaluated
 * the fields of a document they computed a second time.
 * <p>
 * The documents are read one at a time and not held: what is kept is one set of accumulators per key, and the values a {@code $push}
 * gathers, and the distinct ones an {@code $addToSet} keeps. They are counted against the heap limits, as the groups of a SQL
 * {@code GROUP BY} are.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class MongoGroupStage {
  /** The estimated bytes of the entry of a group, and of each of its accumulators, beside the values they hold. */
  private static final int GROUP_BYTES       = 64;
  private static final int ACCUMULATOR_BYTES = 48;
  /** The estimated bytes of a value in the sets of an {@code $addToSet}, beside the value. */
  private static final int SET_ENTRY_BYTES   = 64;

  private final MongoExpression                   keyExpression;
  private final UnaryOperator<Object>             groupOf;
  private final Collection<Supplier<Accumulator>> accumulators;
  /** The operand of each accumulator, in the order of {@link #accumulators}. */
  private final MongoExpression[]                 operands;

  private MongoGroupStage(final Object keyExpression, final UnaryOperator<Object> groupOf, final Document accumulators) {
    this.keyExpression = MongoExpression.of(keyExpression);
    this.groupOf = groupOf;
    this.accumulators = Accumulator.parse(accumulators).values();
    this.operands = new MongoExpression[this.accumulators.size()];
    int i = 0;
    for (final Supplier<Accumulator> accumulator : this.accumulators)
      operands[i++] = MongoExpression.of(accumulator.get().getExpression());
  }

  /**
   * @param specification of a {@code $group} the library has parsed, which refuses a malformed one
   */
  static MongoGroupStage ofGroup(final Document specification) {
    return new MongoGroupStage(specification.get(Constants.ID_FIELD), UnaryOperator.identity(), specification);
  }

  /**
   * @param specification of a {@code $bucket} the library has parsed, which refuses a malformed one. The library checks the order of
   *                      the boundaries with the comparator of its sort: it is checked here with the one that places the values
   */
  static MongoGroupStage ofBucket(final Document specification) {
    final List<?> boundaries = (List<?>) specification.get("boundaries");
    final Object defaultBucket = specification.getOrMissing("default");
    for (int i = 1; i < boundaries.size(); i++)
      if (MongoQueryMatcher.compareValues(boundaries.get(i - 1), boundaries.get(i)) >= 0)
        throw new MongoServerError(40194,
            "The 'boundaries' option to $bucket must be sorted, but elements " + (i - 1) + " and " + i + " are not in ascending order ("
                + boundaries.get(i - 1) + " is not less than " + boundaries.get(i) + ").");
    if (!(defaultBucket instanceof Missing) && MongoQueryMatcher.compareValues(defaultBucket, boundaries.getFirst()) >= 0
        && MongoQueryMatcher.compareValues(defaultBucket, boundaries.getLast()) < 0)
      throw new MongoServerError(40199,
          "The $bucket 'default' field must be less than the lowest boundary or greater than or equal to the highest boundary.");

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
   *
   * @param heap what the groups are counted against; the caller releases it
   */
  Stream<Document> apply(final Stream<Document> stream, final OperationHeapLimit heap, final MongoPipelineLimits limits) {
    final Map<Object, Accumulator[]> groups = new TreeMap<>(MongoQueryMatcher::compareValues);
    // the values each $addToSet has kept: the library's accumulator does not tell a value it keeps from one it already has
    final Map<Accumulator, Set<Object>> sets = new IdentityHashMap<>();
    stream.forEachOrdered(document -> {
      limits.nextDocument();
      final Object value = keyExpression.evaluate(document);
      final Object key = groupOf.apply(value instanceof Missing ? null : value);
      Accumulator[] group = groups.get(key);
      if (group == null) {
        group = newAccumulators();
        heap.add(groups.size() + 1L, key, GROUP_BYTES + ACCUMULATOR_BYTES * group.length + MongoResultHeap.overheadOf(key));
        groups.put(key, group);
      }
      for (int i = 0; i < group.length; i++) {
        final Accumulator accumulator = group[i];
        final Object operand = operands[i].evaluate(document);
        if (accumulator instanceof PushAccumulator && !(operand instanceof Missing))
          heap.chargeElement(operand, MongoResultHeap.overheadOf(operand));
        else if (accumulator instanceof AddToSetAccumulator && !Missing.isNullOrMissing(operand)) {
          if (!sets.computeIfAbsent(accumulator, ignored -> new HashSet<>()).add(operand))
            continue;
          heap.chargeElement(operand, SET_ENTRY_BYTES + MongoResultHeap.overheadOf(operand));
        }
        accumulator.aggregate(operand);
      }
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
