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

  /** As {@link #scoreFunctionFor(PQVectors, VectorFloat)}, with the kernels of {@code util}. */
  static ScoreFunction.ApproximateScoreFunction scoreFunctionFor(final PQVectors codes, final VectorFloat<?> query,
      final VectorUtilSupport util) {
    final ProductQuantization pq = codes.getCompressor();
    return scoreFunctionFor(codes, query, VTS.createFloatVector(pq.getSubspaceCount() * pq.getClusterCount()), util);
  }

  /**
   * As {@link #scoreFunctionFor(PQVectors, VectorFloat)}, filling {@code partialSums} ({@code subspaces * clusters} long) with
   * the squared distance of every centroid of every subspace to the matching part of {@code query}. The function reads the
   * table at every call, so it is valid until the table is filled again. The function owns the buffer its codes are copied
   * into (see {@link #codeOf}), so like the table it belongs to the one thread that scores with it.
   */
  private static ScoreFunction.ApproximateScoreFunction scoreFunctionFor(final PQVectors codes, final VectorFloat<?> query,
      final VectorFloat<?> partialSums, final VectorUtilSupport util) {
    final ProductQuantization pq = codes.getCompressor();
    final int subspaces = pq.getSubspaceCount();
    final int clusters = pq.getClusterCount();
    // The codes are of the vector minus the global centroid, so the query is centred the same way
    final VectorFloat<?> centroid = pq.getGlobalCentroid();
    final VectorFloat<?> centredQuery = centroid == null ? query : UTIL.sub(query, centroid);
    int offset = 0;
    for (int m = 0; m < subspaces; m++) {
      final int size = pq.getSubvectorSize(m);
      util.calculatePartialSums(pq.getCodebookVector(m), m, size, clusters, centredQuery, offset, VectorSimilarityFunction.EUCLIDEAN,
          partialSums);
      offset += size;
    }
    final ByteSequence<?> code = VTS.createByteSequence(subspaces);
    return node -> 1 / util.assembleAndSum(partialSums, clusters, codeOf(codes, node, code));
  }

  /**
   * The code of {@code node}, copied into {@code into} (a sequence of its own, as long as a code) and answered as it.
   * {@link PQVectors#get(int)} hands a code out as a slice of the chunk that holds it, and jvector's vector kernels
   * ({@code assembleAndSum}, {@code assembleAndSumPQ}) take only a sequence over a whole array: where the preferred vector width
   * of the CPU is 256 bits or more the Panama kernels cast the argument and a slice fails with a {@code ClassCastException}
   * (the build of every index of 8 or more subspaces, issue #15216), where it is narrower the default kernels read through the
   * interface and nothing is seen. jvector's own functions give the kernels the chunk and an offset, which are package private.
   */
  private static ByteSequence<?> codeOf(final PQVectors codes, final int node, final ByteSequence<?> into) {
    final ByteSequence<?> code = codes.get(node);
    System.arraycopy((byte[]) code.get(), code.offset(), (byte[]) into.get(), into.offset(), into.length());
    return into;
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

  /** As {@link #buildScoreProvider(PQVectors)}, with the kernels of {@code util}. */
  static BuildScoreProvider buildScoreProvider(final PQVectors codes, final VectorUtilSupport util) {
    final ProductQuantization pq = codes.getCompressor();
    final int subspaces = pq.getSubspaceCount();
    final int clusters = pq.getClusterCount();
    final int dimensions = codes.getOriginalSize() / Float.BYTES;
    final ThreadLocal<VectorFloat<?>> decoded = ThreadLocal.withInitial(() -> VTS.createFloatVector(dimensions));
    final ThreadLocal<VectorFloat<?>> partialSums = ThreadLocal.withInitial(() -> VTS.createFloatVector(subspaces * clusters));
    // The code a diversity function compares with the one of its node: filled and read inside one call, so a thread shares it
    final ThreadLocal<ByteSequence<?>> comparedCode = ThreadLocal.withInitial(() -> VTS.createByteSequence(subspaces));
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
        final ByteSequence<?> code1 = codeOf(codes, node1, VTS.createByteSequence(subspaces));
        return node2 -> 1 / util.assembleAndSumPQ(codebookPartialSums, subspaces, code1, 0, codeOf(codes, node2, comparedCode.get()), 0,
            clusters);
      }
    };
  }
}
