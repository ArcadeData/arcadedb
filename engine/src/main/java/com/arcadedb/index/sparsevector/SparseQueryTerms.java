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
package com.arcadedb.index.sparsevector;

import java.util.Arrays;

/**
 * The dimensions of a sparse query with their weights, each dimension once. A dot product is linear, so the entries of a
 * repeated dimension score the same as one entry holding the sum of their weights.
 *
 * @param dims    the query dimensions
 * @param weights the weight of each of them, parallel to {@code dims}
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public record SparseQueryTerms(int[] dims, float[] weights) {
  /**
   * Sums the weights of the repeated dimensions. A query that names every dimension once is returned on its own arrays,
   * untouched; one with repetitions comes back ordered by dimension.
   *
   * @throws IllegalArgumentException if the two arrays differ in length, or a query with repeated dimensions holds a weight
   *                                  that is negative or not finite, which a sum could hide from the scorer
   */
  public static SparseQueryTerms of(final int[] dims, final float[] weights) {
    if (dims.length != weights.length)
      throw new IllegalArgumentException("queryDims and queryWeights must have equal length");

    int ascending = 1;
    while (ascending < dims.length && dims[ascending - 1] < dims[ascending])
      ++ascending;
    if (ascending >= dims.length)
      return new SparseQueryTerms(dims, weights);

    final int[] sorted = dims.clone();
    Arrays.sort(sorted);
    int distinct = 1;
    for (int i = 1; i < sorted.length; i++)
      if (sorted[i] != sorted[distinct - 1])
        sorted[distinct++] = sorted[i];
    if (distinct == dims.length)
      return new SparseQueryTerms(dims, weights);

    final int[] merged = Arrays.copyOf(sorted, distinct);
    final double[] sums = new double[distinct];
    for (int i = 0; i < dims.length; i++) {
      final float weight = weights[i];
      if (Float.isNaN(weight) || Float.isInfinite(weight))
        throw new IllegalArgumentException("query weights must be finite numbers; got " + weight);
      if (weight < 0.0f)
        throw new IllegalArgumentException("query weights must be non-negative; got " + weight);
      sums[Arrays.binarySearch(merged, dims[i])] += weight;
    }

    final float[] mergedWeights = new float[distinct];
    for (int i = 0; i < distinct; i++)
      mergedWeights[i] = (float) Math.min(sums[i], Float.MAX_VALUE);
    return new SparseQueryTerms(merged, mergedWeights);
  }
}
