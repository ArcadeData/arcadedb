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
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.Arrays;

/**
 * Normalizes scores using min-max normalization to [0, 1] range.
 * Formula: normalized = (value - min) / (max - min)
 *
 * Accepts array-like input: float[], Object[], or List.
 * Returns float[] with all values normalized to [0, 1] range.
 *
 * Edge case: If all values are the same, returns array of 0.5 (midpoint).
 * If only one value, returns array of [1.0].
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionVectorNormalizeScores extends SQLFunctionVectorAbstract {
  public static final String NAME = "vector.normalizeScores";

  public SQLFunctionVectorNormalizeScores() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    checkArity(params);

    final Object scoresObj = params[0];
    if (scoresObj == null)
      return null;

    final float[] scores = toFloatArray(scoresObj);

    if (scores.length == 0)
      return scores;

    // Find min and max values. Seeded with the infinities, not scores[0]: a NaN never compares as smaller or larger, so a NaN
    // seed stayed the extreme and turned every score NaN, while a NaN anywhere else was skipped (#14475). A NaN is now skipped
    // wherever it is, like a missing score, and stays NaN in its own slot
    float min = Float.POSITIVE_INFINITY;
    float max = Float.NEGATIVE_INFINITY;
    for (final float score : scores) {
      if (score < min)
        min = score;
      if (score > max)
        max = score;
    }

    // Handle edge case: all values are the same -> fill with the midpoint
    if (min == max) {
      final float[] result = new float[scores.length];
      Arrays.fill(result, 0.5f);
      for (int i = 0; i < scores.length; i++)
        if (Float.isNaN(scores[i]))
          result[i] = Float.NaN;
      return result;
    }

    // Normalize to [0, 1]. In double: max - min of two finite floats can overflow a float (-3e38 .. 3e38), which made every
    // score but the minimum come out NaN or 0
    final float[] normalized = new float[scores.length];
    final double range = (double) max - min;
    for (int i = 0; i < scores.length; i++)
      normalized[i] = (float) (((double) scores[i] - min) / range);

    return normalized;
  }

  public String getSyntax() {
    return NAME + "(<scores_array>)";
  }
}
