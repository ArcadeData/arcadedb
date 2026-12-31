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
package com.arcadedb.index.vector;

import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.graph.similarity.SearchScoreProvider;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtilSupport;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

/**
 * The PRODUCT-quantized EUCLIDEAN scores on the engine's scale, the reciprocal squared distance {@code 1 / d^2} that
 * {@link FlatVectorCache#similarity(VectorSimilarityFunction, VectorFloat, VectorFloat)} gives the exact paths (issue #15216).
 * <p>
 * jvector's PQ score functions ({@link PQVectors#precomputedScoreFunctionFor}, {@link PQVectors#diversityFunctionFor}) return
 * {@code 1 / (1 + d^2)} over the PQ-approximated squared distance, and a float cannot hold {@code 1 + x} for {@code x} below
 * about 6e-8: at small coordinate scales every pair scores {@code 1.0f}, the build walk and the diversity pruning tie, and a
 * search without a re-rank reads every row back at distance 0. A saturated score cannot be turned back into the distance it
 * lost, and jvector has no hook for the score formula, so the squared distance is assembled here from the same per-subspace
 * partial sums, with the same kernels ({@link VectorUtilSupport#calculatePartialSums}, {@link VectorUtilSupport#assembleAndSum},
 * {@link ProductQuantization#createCodebookPartialSums}, {@link VectorUtilSupport#assembleAndSumPQ}), over the public
 * codebook accessors of {@link ProductQuantization}. Only the last step differs: {@code 1 / d^2} in place of
 * {@code 1 / (1 + d^2)}. Both decrease with the distance, so wherever jvector's score has not saturated the two rank alike.
 * <p>
 * Every score is positive (a squared distance that overflows the float scores {@code 0.0f}) and two vectors with the same code
 * score {@code +Infinity}, as identical vectors do on the exact paths; {@code LSMVectorIndex.scoreToDistance} reads both back.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class EuclideanPQScores {
  private static final VectorTypeSupport VTS  = VectorApiSupport.jvectorProvider().getVectorTypeSupport();
  private static final VectorUtilSupport UTIL = VectorApiSupport.jvectorProvider().getVectorUtilSupport();

  private EuclideanPQScores() {
  }

  /**
   * The score function of {@code query} against every code of {@code codes}: the counterpart of
   * {@code codes.precomputedScoreFunctionFor(query, EUCLIDEAN)}, with its own table of partial sums, so two score functions of
   * one thread never share it.
   */
  static ScoreFunction.ApproximateScoreFunction scoreFunctionFor(final PQVectors codes, final VectorFloat<?> query) {
    return scoreFunctionFor(codes, query, UTIL);
  }

  /**
   * As {@link #scoreFunctionFor(PQVectors, VectorFloat)} on the kernels of {@code util}, which a test wraps to see what the
   * kernels are given.
   */
  static ScoreFunction.ApproximateScoreFunction scoreFunctionFor(final PQVectors codes, final VectorFloat<?> query,
      final VectorUtilSupport util) {
    final ProductQuantization pq = codes.getCompressor();
    return scoreFunctionFor(codes, query, VTS.createFloatVector(pq.getSubspaceCount() * pq.getClusterCount()), util);
  }

  /**
   * As {@link #scoreFunctionFor(PQVectors, VectorFloat)}, filling {@code partialSums} ({@code subspaces * clusters} long) with
   * the squared distance of every centroid of every subspace to the matching part of {@code query}. The function reads the
   * table at every call, so it is valid until the table is filled again.
   */
  private static ScoreFunction.ApproximateScoreFunction scoreFunctionFor(final PQVectors codes, final VectorFloat<?> query,
      final VectorFloat<?> partialSums, final VectorUtilSupport util) {
    final ProductQuantization pq = codes.getCompressor();
    final int subspaces = pq.getSubspaceCount();
    final int clusters = pq.getClusterCount();
    // The codes are of the vector minus the global centroid, so the query is centred the same way
    final VectorFloat<?> centroid = pq.getGlobalCentroid();
    final VectorFloat<?> centredQuery = centroid == null ? query : util.sub(query, centroid);
    int offset = 0;
    for (int m = 0; m < subspaces; m++) {
      final int size = pq.getSubvectorSize(m);
      util.calculatePartialSums(pq.getCodebookVector(m), m, size, clusters, centredQuery, offset, VectorSimilarityFunction.EUCLIDEAN,
          partialSums);
      offset += size;
    }
    // Used by the thread that asked for it, as every function of the build provider is, so the code buffer is not shared
    final ByteSequence<?> plain = VTS.createByteSequence(subspaces);
    return node -> 1 / util.assembleAndSum(partialSums, clusters, plainCode(codes.get(node), plain));
  }

  /**
   * {@code code}, a code of {@link PQVectors#get(int)}, copied into {@code plain} and answered as that. {@code PQVectors.get}
   * gives a slice of the chunk that holds the code, and jvector's AVX-512 kernels read every sequence through a cast to
   * {@code ArrayByteSequence} (what {@code PQVectors} itself hands them is the chunk and an offset), so a slice reaches them as a
   * {@link ClassCastException} on a CPU that has them and as a score everywhere else. Copied element by element, as
   * {@code LSMVectorIndex.copyNonZeroCode} does: {@code ByteSequence.copyFrom} does not take a slice as its source.
   */
  private static ByteSequence<?> plainCode(final ByteSequence<?> code, final ByteSequence<?> plain) {
    final int length = plain.length();
    for (int i = 0; i < length; i++)
      plain.set(i, code.get(i));
    return plain;
  }

  /**
   * The graph-build provider of a PRODUCT-quantized EUCLIDEAN index: jvector's
   * {@link BuildScoreProvider#pqBuildScoreProvider(VectorSimilarityFunction, PQVectors)} with every score function on the
   * engine's scale. Like jvector's, the search functions decode the node and score its reconstruction against the codes, the
   * diversity functions compare two codes through the codebook's own table of centroid-to-centroid squared distances, no
   * function is re-ranked, and the centroid is the codebook's. The per-thread buffers follow jvector's provider too: a
   * function is used by the thread that asked for it, before that thread asks for the next.
   */
  static BuildScoreProvider buildScoreProvider(final PQVectors codes) {
    return buildScoreProvider(codes, UTIL);
  }

  /** As {@link #buildScoreProvider(PQVectors)} on the kernels of {@code util}, which a test wraps to see what they are given. */
  static BuildScoreProvider buildScoreProvider(final PQVectors codes, final VectorUtilSupport util) {
    final ProductQuantization pq = codes.getCompressor();
    final int subspaces = pq.getSubspaceCount();
    final int clusters = pq.getClusterCount();
    final int dimensions = codes.getOriginalSize() / Float.BYTES;
    final ThreadLocal<VectorFloat<?>> decoded = ThreadLocal.withInitial(() -> VTS.createFloatVector(dimensions));
    final ThreadLocal<VectorFloat<?>> partialSums = ThreadLocal.withInitial(() -> VTS.createFloatVector(subspaces * clusters));
    final VectorFloat<?> codebookPartialSums = pq.createCodebookPartialSums(VectorSimilarityFunction.EUCLIDEAN);

    return new BuildScoreProvider() {
      @Override
      public boolean isExact() {
        return false;
      }

      @Override
      public VectorFloat<?> approximateCentroid() {
        return pq.getOrComputeCentroid();
      }

      @Override
      public SearchScoreProvider searchProviderFor(final VectorFloat<?> vector) {
        return new DefaultSearchScoreProvider(scoreFunctionFor(codes, vector, partialSums.get(), util));
      }

      @Override
      public SearchScoreProvider searchProviderFor(final int node1) {
        final VectorFloat<?> vector = decoded.get();
        pq.decode(codes.get(node1), vector);
        return searchProviderFor(vector);
      }

      @Override
      public SearchScoreProvider diversityProviderFor(final int node1) {
        return new DefaultSearchScoreProvider(diversityScoreFunctionFor(node1));
      }

      @Override
      public ScoreFunction.ApproximateScoreFunction diversityScoreFunctionFor(final int node1) {
        final ByteSequence<?> code1 = plainCode(codes.get(node1), VTS.createByteSequence(subspaces));
        final ByteSequence<?> code2 = VTS.createByteSequence(subspaces);
        return node2 -> 1 / util.assembleAndSumPQ(codebookPartialSums, subspaces, code1, 0, plainCode(codes.get(node2), code2), 0,
            clusters);
      }
    };
  }
}
