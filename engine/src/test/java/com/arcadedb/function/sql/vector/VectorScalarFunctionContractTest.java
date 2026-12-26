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

import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.CommandContext;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The documented refusals and boundaries of the scalar {@code vector.*} functions that no test pinned: a refusal that went
 * missing turned into a silently wrong value or a JDK exception (a vector difference truncated to the shorter operand, a
 * dequantization on another scale, NaN quantized to a code), and a threshold read with the wrong comparison counted the elements
 * at the threshold on the wrong side.
 */
class VectorScalarFunctionContractTest {
  private static final CommandContext NO_CONTEXT = null;

  private static Object call(final SQLFunctionVectorAbstract function, final Object... args) {
    return function.execute(null, null, null, args, NO_CONTEXT);
  }

  @Test
  void subtractRefusesVectorsOfDifferentDimensionsAndTwoScalars() {
    final SQLFunctionVectorSubtract subtract = new SQLFunctionVectorSubtract();
    // the shorter vector first would otherwise answer a difference silently truncated to its length
    assertThatThrownBy(() -> call(subtract, new float[] { 1, 2 }, new float[] { 1, 2, 3 }))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("same dimension");
    assertThatThrownBy(() -> call(subtract, new float[] { 1, 2, 3 }, new float[] { 1, 2 }))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("same dimension");
    assertThatThrownBy(() -> call(subtract, 1, 2))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be a vector");
  }

  @Test
  void cosineSimilarityRefusesVectorsOfDifferentDimensionsAndEmptyOnes() {
    final SQLFunctionVectorCosineSimilarity cosine = new SQLFunctionVectorCosineSimilarity();
    assertThatThrownBy(() -> call(cosine, new float[] { 1, 2 }, new float[] { 1, 2, 3 }))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("same dimension");
    // 0/0: the one value an empty pair has no answer for
    assertThatThrownBy(() -> call(cosine, new float[0], new float[0]))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be empty");
  }

  @Test
  void elementWiseAggregatesRefuseRowsOfAnotherDimension() {
    for (final SQLFunctionVectorAbstract aggregate : List.of(new SQLFunctionVectorMax(), new SQLFunctionVectorMin(),
        new SQLFunctionVectorSum())) {
      call(aggregate, new float[] { 1, 2 });
      // a longer row after a shorter one would otherwise be truncated, or read past the end of the running vector
      assertThatThrownBy(() -> call(aggregate, new float[] { 1, 2, 3 }))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("same dimension");
    }
  }

  @Test
  void degenerateArgumentsOfTheScalarFunctionsFollowTheFamilyRule() {
    // an empty vector answers what a zero vector answers, unless the function has no value on it
    assertThat((float[]) call(new SQLFunctionVectorNormalizeScores(), new float[0])).isEmpty();
    assertThatThrownBy(() -> call(new SQLFunctionVectorVariance(), new float[0]))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be empty");
    // a NULL argument answers NULL, whichever of the two it is
    final Object sparse = call(new SQLFunctionVectorSparseCreate(), List.of(0, 2), List.of(1.0, 2.0), 3);
    assertThat(call(new SQLFunctionVectorSparseDot(), null, sparse)).isNull();
    assertThat(call(new SQLFunctionVectorSparseDot(), sparse, null)).isNull();
    // an Object[] (a Java caller's argument) is read like a list
    assertThat(call(new SQLFunctionVectorHasNull(), (Object) new Object[] { 1.0f, null })).isEqualTo(true);
    assertThat(call(new SQLFunctionVectorHasNull(), (Object) new Object[] { 1.0f, 2.0f })).isEqualTo(false);
  }

  @Test
  void inclusiveBoundsAreAccepted() {
    // min == max clips every element to that value
    assertThat((float[]) call(new SQLFunctionVectorClip(), new float[] { 1, 5 }, 2.5f, 2.5f)).containsExactly(2.5f, 2.5f);
    // a tolerance of 0 is valid, and a vector of norm exactly 1 is normalized within it
    assertThat(call(new SQLFunctionVectorIsNormalized(), new float[] { 1, 0 }, 0.0f)).isEqualTo(true);
    assertThat(call(new SQLFunctionVectorIsNormalized(), new float[] { 0.6f, 0.8f }, 0.5f)).isEqualTo(true);
    // the natural logarithm requires a positive score: 0 is refused, not answered -Infinity
    assertThatThrownBy(() -> call(new SQLFunctionVectorScoreTransform(), 0.0f, "LOG"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("requires positive score");
  }

  @Test
  void sparseCreateRefusesIndicesItCannotPlace() {
    final SQLFunctionVectorSparseCreate create = new SQLFunctionVectorSparseCreate();
    assertThatThrownBy(() -> call(create, List.of(0, 1), List.of(1.0)))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("same length");
    assertThatThrownBy(() -> call(create, List.of(-1), List.of(1.0)))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("non-negative");
    assertThatThrownBy(() -> call(create, List.of(0, 5), List.of(1.0, 2.0), 3))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("out of bounds");
    assertThatThrownBy(() -> call(create, List.of(0), List.of(1.0), 0))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be positive");
    assertThatThrownBy(() -> call(create, List.of(0), List.of(1.0), "3"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be a number");
    // the largest index one below the dimensions fits
    assertThat((float[]) call(new SQLFunctionVectorSparseToDense(), call(create, List.of(0, 2), List.of(1.0, 2.0), 3)))
        .containsExactly(1.0f, 0.0f, 2.0f);
  }

  @Test
  void multiScoreRefusesWhatHasNoScoreAndAnswersNullForNullWeights() {
    final SQLFunctionVectorMultiScore multiScore = new SQLFunctionVectorMultiScore();
    assertThatThrownBy(() -> call(multiScore, new float[0], "MAX"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be empty");
    assertThatThrownBy(() -> call(multiScore, new float[] { 1, 3 }, "WEIGHTED"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("requires a weights array");
    // weights summing to zero have no weighted average: a division by zero would answer Infinity or NaN
    assertThatThrownBy(() -> call(multiScore, new float[] { 1, 3 }, "WEIGHTED", new float[] { 1, -1 }))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Sum of weights cannot be zero");
    // a NULL argument answers NULL, the rule of the whole vector.* family
    assertThat(call(multiScore, new float[] { 1, 3 }, "WEIGHTED", null)).isNull();
    assertThat(call(multiScore, new float[] { 1, 3 }, "WEIGHTED", Map.of("weights", List.of(1, 3)))).isEqualTo(2.5f);
  }

  @Test
  void quantizeInt8RefusesNonFiniteValues() {
    final SQLFunctionVectorQuantizeInt8 quantize = new SQLFunctionVectorQuantizeInt8();
    assertThatThrownBy(() -> call(quantize, new float[] { 1, Float.NaN, 3 }))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("requires finite values");
    assertThatThrownBy(() -> call(quantize, new float[] { 1, Float.POSITIVE_INFINITY, 3 }))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("requires finite values");
  }

  @Test
  void dequantizeInt8RefusesAScaleOtherThanTheResultsOwnAndDegenerateBytes() {
    final SQLFunctionVectorDequantizeInt8 dequantize = new SQLFunctionVectorDequantizeInt8();
    final Object quantized = call(new SQLFunctionVectorQuantizeInt8(), new float[] { 0.1f, 0.5f, 0.9f });

    // the embedded min/max are the only scale that reconstructs the values: a conflicting explicit one is refused, either bound
    assertThatThrownBy(() -> call(dequantize, quantized, 0.0f, null))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Explicit min");
    assertThatThrownBy(() -> call(dequantize, quantized, null, 5.0f))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Explicit max");
    assertThatThrownBy(() -> call(dequantize, quantized, "abc", null))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Explicit min");
    // the redundant call with the embedded values is accepted and answers what the one-argument form answers
    assertThat((float[]) call(dequantize, quantized, 0.1f, 0.9f)).containsExactly((float[]) call(dequantize, quantized));

    // the three-argument form reads codes in [-128, 127] on the given scale: (code + 128) / 255 * (max - min) + min
    assertThat((float[]) call(dequantize, new byte[] { -128, 127 }, 0.0f, 1.0f)).containsExactly(0.0f, 1.0f);
    assertThat((float[]) call(dequantize, List.of(-128, 127), 2.0f, 4.0f)).containsExactly(2.0f, 4.0f);
    assertThat(call(dequantize, new byte[] { 1 }, null, 1.0f)).isNull();
    // two arguments are no accepted count: the bytes without a max would be read on no scale at all
    assertThatThrownBy(() -> call(dequantize, new byte[] { 1 }, 0.0f))
        .hasMessageContaining("1 or 3 arguments");
    assertThatThrownBy(() -> call(dequantize, new byte[0], 0.0f, 1.0f))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be empty");
    assertThatThrownBy(() -> call(dequantize, new byte[] { 1 }, Float.NaN, 1.0f))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be finite");
    assertThatThrownBy(() -> call(dequantize, new byte[] { 1 }, 0.0f, Float.POSITIVE_INFINITY))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be finite");
  }

  @Test
  void sparsityThresholdIsStrictForTheFractionAndInclusiveForL0() {
    final SQLFunctionVectorSparsity sparsity = new SQLFunctionVectorSparsity();
    // FRACTION counts |x| < threshold, L0 counts |x| >= threshold: an element AT the threshold is significant for both
    assertThat(call(sparsity, new float[] { 0.5f, -0.5f, 1.0f, 0.0f }, 0.5f)).isEqualTo(0.25f);
    assertThat(call(sparsity, new float[] { 0.5f, -0.5f, 1.0f, 0.0f }, 0.5f, "L0")).isEqualTo(3);
    assertThatThrownBy(() -> call(sparsity, new float[0]))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be empty");
  }

  @Test
  void dequantizeBinaryMapsTheBitsOntoTheExplicitLowAndHighValues() {
    final Object quantized = call(new SQLFunctionVectorQuantizeBinary(), new float[] { 1.0f, -1.0f, 2.0f, -2.0f, 0.5f });
    final SQLFunctionVectorDequantizeBinary dequantize = new SQLFunctionVectorDequantizeBinary();
    final float[] unit = (float[]) call(dequantize, quantized);
    final float[] scaled = (float[]) call(dequantize, quantized, 0.0f, 5.0f);
    assertThat(scaled).hasSize(unit.length);
    for (int i = 0; i < unit.length; i++)
      assertThat(scaled[i]).isEqualTo(unit[i] == 1.0f ? 5.0f : 0.0f);
  }

  @Test
  void rrfScoreReadsPrimitiveRankArraysAsListsAndRefusesAThirdArgumentOfTheArrayForm() {
    final SQLFunctionVectorRRFScore rrf = new SQLFunctionVectorRRFScore();
    final float expected = (float) (1.0 / (60 + 1) + 1.0 / (60 + 3));
    // the shapes the HTTP handler gives a JSON array of integers
    assertThat(call(rrf, new long[] { 1, 3 })).isEqualTo(expected);
    assertThat(call(rrf, new int[] { 1, 3 })).isEqualTo(expected);
    assertThat(call(rrf, List.of(1, 3))).isEqualTo(expected);
    assertThatThrownBy(() -> call(rrf, List.of(1, 3), Map.of("k", 1), 3)).isInstanceOf(CommandSQLParsingException.class);
  }

  @Test
  void neighborsRefusesOptionsWithNoMeaningBeforeItSearches() {
    final SQLFunctionVectorNeighbors neighbors = new SQLFunctionVectorNeighbors();
    final List<Double> query = List.of(1.0, 0.0);
    // a group of no member, a NaN radius and a negative rerank are caller mistakes, refused before any index is looked up
    assertThatThrownBy(() -> call(neighbors, "Doc[embedding]", query, 3, Map.of("groupBy", "g", "groupSize", 0)))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("groupSize must be >= 1");
    assertThatThrownBy(() -> call(neighbors, "Doc[embedding]", query, 3, Map.of("maxDistance", Double.NaN)))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("maxDistance must be a number");
    assertThatThrownBy(() -> call(neighbors, "Doc[embedding]", query, 3, Map.of("rerank", -1)))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("rerank must be >= 0");
    // k = 0 is an empty request, as LIMIT 0 is, also answered before any index is looked up
    assertThat((List<?>) call(neighbors, "Doc[embedding]", query, 0)).isEmpty();
  }
}
