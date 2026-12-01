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
package com.arcadedb.function.vector;

import com.arcadedb.function.StatelessFunction;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.query.sql.executor.CommandContext;

/**
 * vector.similarity.euclidean(a, b) - computes euclidean similarity between two vectors.
 * Returns 1 / (1 + euclidean_distance^2) per Neo4j semantics.
 * The squared distance is taken directly from {@link VectorUtils#squaredL2DistanceDouble(float[], float[])}: squaring the
 * float distance would round d^2 through a float sqrt, and the double sum cannot overflow (#12023).
 */
public class VectorSimilarityEuclideanFunction implements StatelessFunction {
  @Override
  public String getName() {
    return "vector.similarity.euclidean";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null || args[1] == null)
      return null;
    final float[] v1 = VectorUtils.toFloatArrayOfCoordinates(args[0]);
    final float[] v2 = VectorUtils.toFloatArrayOfCoordinates(args[1]);
    VectorUtils.validateSameDimension(v1, v2);
    return 1.0 / (1.0 + VectorUtils.squaredL2DistanceDouble(v1, v2));
  }
}
