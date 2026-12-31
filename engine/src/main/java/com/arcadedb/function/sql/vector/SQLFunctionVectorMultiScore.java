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
package com.arcadedb.function.sql.vector;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Combines multiple scores from different vectors using a fusion method.
 * Supports ColBERT-style multi-vector scoring where each token contributes independently.
 *
 * Fusion methods:
 * - MAX: Returns maximum score (ColBERT style)
 * - AVG: Returns average of all scores
 * - MIN: Returns minimum score
 * - WEIGHTED: Weighted average (requires equal-length arrays for weights and scores)
 *
 * Example (ColBERT): multiVectorScore([0.9, 0.7, 0.8], 'MAX') → 0.9
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionVectorMultiScore extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.multiScore";

  private static final Set<String> OPTIONS = Set.of("weights");

  public enum FusionMethod {
    MAX,
    AVG,
    MIN,
    WEIGHTED
  }

  public SQLFunctionVectorMultiScore() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    final Object scoresObj = params[0];
    final Object methodObj = params[1];

    if (scoresObj == null || methodObj == null)
      return null;

    final float[] scores = toFloatArray(scoresObj);

    if (scores.length == 0)
      throw new CommandSQLParsingException("Scores array cannot be empty");

    // Parse method
    final String methodStr;
    if (methodObj instanceof String str) {
      methodStr = str.toUpperCase(Locale.ROOT);
    } else {
      throw new CommandSQLParsingException("Method must be a string, found: " + methodObj.getClass().getSimpleName());
    }

    // Parse fusion method
    FusionMethod method;
    try {
      method = FusionMethod.valueOf(methodStr);
    } catch (final IllegalArgumentException e) {
      throw new CommandSQLParsingException("Unknown fusion method: " + methodStr + ". Supported: MAX, AVG, MIN, WEIGHTED");
    }

    // Handle WEIGHTED separately (needs weight array)
    if (method == FusionMethod.WEIGHTED) {
      if (params.length < 3)
        throw new CommandSQLParsingException(
            "WEIGHTED method requires a weights array, either positionally (<weights>) or via { weights: [...] }");

      Object weightsObj = params[2];
      if (weightsObj instanceof Map<?, ?> rawMap) {
        final FunctionOptions opts = new FunctionOptions(NAME, rawMap, OPTIONS);
        weightsObj = opts.get("weights");
      }
      if (weightsObj == null)
        return null;

      final float[] weights = toFloatArray(weightsObj);
      if (weights.length != scores.length)
        throw new CommandSQLParsingException("Scores and weights arrays must have same length");

      return weightedAverage(scores, weights);
    }

    // Regular fusion methods
    return switch (method) {
      case MAX -> max(scores);
      case AVG -> avg(scores);
      case MIN -> min(scores);
      case WEIGHTED -> throw new CommandSQLParsingException("WEIGHTED requires weights parameter");
    };
  }

  // Math.max/Math.min, not a > / < seeded with scores[0]: a NaN never compares as larger or smaller, so a NaN in the first slot
  // stayed the answer and a NaN anywhere else was skipped (#14475). A NaN now propagates wherever it is, as AVG and the
  // vector.max / vector.min aggregates do
  private float max(final float[] scores) {
    float result = scores[0];
    for (final float score : scores)
      result = Math.max(result, score);
    return result;
  }

  private float min(final float[] scores) {
    float result = scores[0];
    for (final float score : scores)
      result = Math.min(result, score);
    return result;
  }

  private float avg(final float[] scores) {
    // Summed in double: a float running sum overflows to Infinity before an ordinary float average is reached (#12023)
    double sum = 0.0;
    for (final float score : scores)
      sum += score;
    return (float) (sum / scores.length);
  }

  private float weightedAverage(final float[] scores, final float[] weights) {
    double weightedSum = 0.0;
    double weightSum = 0.0;

    for (int i = 0; i < scores.length; i++) {
      weightedSum += (double) scores[i] * weights[i];
      weightSum += weights[i];
    }

    if (weightSum == 0.0)
      throw new CommandSQLParsingException("Sum of weights cannot be zero");

    return (float) (weightedSum / weightSum);
  }

  public String getSyntax() {
    return NAME + "(<scores_array>, <method> [, <weights_array> | { weights: [...] }])";
  }
}
