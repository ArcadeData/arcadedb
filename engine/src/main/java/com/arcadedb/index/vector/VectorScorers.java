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

import com.arcadedb.index.vector.LSMVectorIndex.DeltaVectorEntry;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;

/**
 * How the searches of one {@link LSMVectorIndex} score a candidate: on the stored vectors, on the PQ codes, or on the one-bit codes of
 * a BINARY index. The graph walks, the scans and the delta buffer of one search share one scorer, so their rows are on one scale.
 * <p>
 * It holds no state of a search and takes no lock: the caller holds the read lock and pins the ordinal map and the codes it passes.
 * Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorScorers {
  /**
   * The similarity handed to a graph node whose vector can no longer be read. Every score the engine hands out has
   * {@code 0} as its floor: {@code (1 + cosine) / 2} bottoms out there at {@code cosine = -1}, the EUCLIDEAN
   * {@code 1 / d^2} (issue #14155) approaches it from above as the squared distance grows, and {@code (1 + dot) / 2}
   * bottoms out there for the unit-length vectors JVector documents as the precondition for using
   * {@code DOT_PRODUCT} at all. A node scored this way therefore sorts at or behind every real candidate.
   */
  static final float UNREADABLE_NODE_SCORE = 0.0f;

  private final LSMVectorIndex index;

  VectorScorers(final LSMVectorIndex index) {
    this.index = index;
  }

  /**
   * The scoring function used to walk the graph: the configured similarity for a vector that can be read, and
   * {@link #UNREADABLE_NODE_SCORE} for one that cannot.
   * <p>
   * A deleted vector stays in the graph until the next rebuild and its pages are released as soon as it is
   * tombstoned, so {@link ArcadePageVectorValues} hands back a placeholder rather than null (issue #3715).
   * Scoring that placeholder is meaningless, and for
   * {@code COSINE} it is worse than meaningless: the placeholder's squared magnitude underflows to zero in float,
   * so the similarity comes back {@code Infinity}. That made every tombstone the <i>best</i> candidate in the beam -
   * it displaced the real neighbours a query near deleted data was looking for, and tripped JVector's own
   * {@code 0 <= score <= 1} assertion when they were enabled (issue #5558).
   */
  ScoreFunction.ExactScoreFunction liveOnlyScoreFunction(final VectorFloat<?> queryVector,
      final RandomAccessVectorValues vectors) {
    final VectorSimilarityFunction function = index.getMetadata().similarityFunction;
    if (vectors instanceof final ArcadePageVectorValues pageValues) {
      // Scored where the vector lies, without materializing it (issue #11003), against a query whose norm is worked out once
      final FlatVectorCache.Query query = FlatVectorCache.Query.of(queryVector);
      return node -> {
        final float similarity = pageValues.similarity(node, query, function);
        return Float.isNaN(similarity) ? UNREADABLE_NODE_SCORE : similarity;
      };
    }
    return node -> {
      final VectorFloat<?> vector = vectors.getVector(node);
      if (vector == null)
        return UNREADABLE_NODE_SCORE;
      return FlatVectorCache.similarity(function, queryVector, vector);
    };
  }

  /**
   * How a search scores the candidates it ranks against each other before it answers: a graph ordinal (the brute-force
   * completion, the pre-filter plan) and a row of the delta buffer. Every candidate of one search goes through the same
   * scorer, so the rows a graph walk, a scan and the delta buffer contribute are ranked on one scale (issue #10968).
   */
  interface CandidateScorer {
    /** @return the similarity of the vector at {@code ordinal}, or {@code NaN} when it cannot be read. */
    float ordinal(int ordinal);

    /** @return the similarity of the vector of {@code entry}, or {@code NaN} when it cannot be read. */
    float delta(DeltaVectorEntry entry);
  }

  /** The scorer of every search but a BINARY one: the configured similarity against the vectors {@code vectors} reads. */
  CandidateScorer exactScorer(final VectorFloat<?> queryVector, final RandomAccessVectorValues vectors) {
    final ArcadePageVectorValues pageValues = vectors instanceof final ArcadePageVectorValues p ? p : null;
    final FlatVectorCache.Query query = pageValues != null ? FlatVectorCache.Query.of(queryVector) : null;
    return new CandidateScorer() {
      @Override
      public float ordinal(final int ordinal) {
        // The location says the vector is live, but the read can still fail - a document whose vector property was
        // removed or has the wrong type comes back as the placeholder, not as a vector. Scoring it would pair a real
        // RID with a meaningless distance, and under COSINE with a distance of minus infinity, i.e. first place.
        if (pageValues != null)
          return pageValues.similarity(ordinal, query, index.getMetadata().similarityFunction);
        final VectorFloat<?> vector = vectors != null ? vectors.getVector(ordinal) : null;
        if (vector == null)
          return Float.NaN;
        return FlatVectorCache.similarity(index.getMetadata().similarityFunction, queryVector, vector);
      }

      @Override
      public float delta(final DeltaVectorEntry entry) {
        // Read back when the buffer declined to keep the payload (issue #7357), skipped when even that fails
        final VectorFloat<?> vector = index.deltaVectorOf(entry);
        return vector == null ? Float.NaN : FlatVectorCache.similarity(index.getMetadata().similarityFunction, queryVector, vector);
      }
    };
  }

  /**
   * The scorer of the graph ordinals of a PQ search without a re-rank (issue #14506): the walk's own memory-resident PQ score
   * function, so the rows a {@link VectorExactScan#bruteForceScan} adds to the walk's answer are on the walk's scale and read no
   * vector. Graph ordinals only: the delta rows of a PQ search are put on the PQ scale by
   * {@link VectorExactScan#mergeWithDeltaScanApproximate}, which quantizes them through the codebook
   * pinned with the codes, and the scan never scores the buffer.
   */
  static CandidateScorer approximateScorer(final ScoreFunction.ApproximateScoreFunction scoreFunction) {
    return new CandidateScorer() {
      @Override
      public float ordinal(final int ordinal) {
        return scoreFunction.similarityTo(ordinal);
      }

      @Override
      public float delta(final DeltaVectorEntry entry) {
        throw new IllegalStateException("The PQ scorer of a graph scan scores graph ordinals only");
      }
    };
  }

  /**
   * The scorer of a search: the BINARY one for a BINARY index, else {@link #exactScorer}.
   *
   * @param ordinalMap the ordinals the scorer resolves, the snapshot the search pins with its graph
   */
  CandidateScorer candidateScorer(final float[] queryVector, final VectorFloat<?> queryVectorFloat,
      final RandomAccessVectorValues vectors, final int[] ordinalMap) {
    return index.getMetadata().quantizationType == VectorQuantizationType.BINARY ?
        new BinaryQueryScorer(queryVector, ordinalMap) :
        exactScorer(queryVectorFloat, vectors);
  }

  /**
   * Scores a BINARY search on the one-bit codes the index pages store, as a Hamming distance between the code of the
   * query and the code of each candidate (issue #10968), where the search used to rebuild every candidate as a float
   * vector and score that.
   * <p>
   * The query is quantized by the same rule as the rows, so the number is exactly what the configured similarity gives
   * the two reconstructions ({@link BinaryCodeCache#similarity}, the engine's scale, so the reciprocal squared distance
   * for EUCLIDEAN, issue #14155): every path that still scores reconstructions (a delta row read back from its page,
   * {@link LSMVectorIndex#scoreOrdinalForTest}) agrees with it, and the graph walk, the scans and the delta buffer rank their rows on
   * one scale. The scale is the codes', not the vectors': {@link LSMVectorIndex#findNeighborsFromVector}
   * reranks what this scorer selected on the stored vectors, and that rerank is the answer.
   * <p>
   * Codes come from the index-scoped {@link BinaryCodeCache}, and a miss reads the row from its page into a scratch this
   * scorer owns, so a search allocates nothing per candidate. One instance per search, used by one thread.
   */
  final class BinaryQueryScorer implements CandidateScorer, ScoreFunction.ExactScoreFunction {
    private final long[]              query;
    private final int[]               ordinalMap;
    private final VectorLocationIndex locations;
    private final BinaryCodeCache     cache;
    private final int                 words;
    private final long[]              code;
    private final byte[]              row;
    private final float[]             scales = new float[2];

    private BinaryQueryScorer(final float[] queryVector, final int[] ordinalMap) {
      this.words = BinaryCodeCache.wordsFor(index.getMetadata().dimensions);
      this.query = new long[words];
      this.code = new long[words];
      this.row = new byte[QuantizedBuildVectors.rowBytes(VectorQuantizationType.BINARY, index.getMetadata().dimensions)];
      this.ordinalMap = ordinalMap;
      this.locations = index.vectorIndex();
      this.cache = index.searchCaches().getSearchBinaryCodes();
      encode(queryVector, query);
    }

    /** The graph walk: an unreadable node scores {@link #UNREADABLE_NODE_SCORE}, as {@link #liveOnlyScoreFunction} has it. */
    @Override
    public float similarityTo(final int node) {
      final float similarity = ordinal(node);
      return Float.isNaN(similarity) ? UNREADABLE_NODE_SCORE : similarity;
    }

    @Override
    public float ordinal(final int ordinal) {
      if (ordinalMap == null || ordinal < 0 || ordinal >= ordinalMap.length)
        return Float.NaN;
      return similarity(distanceTo(ordinalMap[ordinal]));
    }

    @Override
    public float delta(final DeltaVectorEntry entry) {
      // A committed row has its code on its page; one of the calling transaction's own rows has none yet (issue #7378),
      // so its vector is quantized here exactly as the page will store it
      if (entry.vectorId != TransactionVectorOverlay.PENDING_VECTOR_ID)
        return similarity(distanceTo(entry.vectorId));
      final VectorFloat<?> vector = index.deltaVectorOf(entry);
      if (vector == null)
        return Float.NaN;
      final float[] components = new float[vector.length()];
      for (int i = 0; i < components.length; i++)
        components[i] = vector.get(i);
      encode(components, code);
      return similarity(BinaryCodeCache.hammingDistance(query, code, words));
    }

    /** @return the Hamming distance to the code of {@code vectorId}, or {@code -1} when it cannot be read. */
    private int distanceTo(final int vectorId) {
      // A map a renumbering compaction translated holds -1 for the vectors that are gone (issue #9241)
      if (vectorId < 0)
        return -1;
      if (cache != null) {
        final int distance = cache.hammingDistance(vectorId, query);
        if (distance >= 0)
          return distance;
      }
      final long offsetAndFlag = locations.getOffsetAndFlag(vectorId);
      if (offsetAndFlag == VectorLocationIndex.ABSENT)
        return -1;
      if (index.readQuantizedRowFromOffset(VectorLocationIndex.offsetOf(offsetAndFlag), VectorLocationIndex.isCompactedOf(offsetAndFlag),
          row, 0, scales) != LSMVectorIndex.ROW_OK)
        return -1;
      BinaryCodeCache.pack(row, 0, index.getMetadata().dimensions, scales[0], code, 0);
      if (cache != null)
        cache.put(vectorId, code, 0);
      return BinaryCodeCache.hammingDistance(query, code, words);
    }

    private float similarity(final int distance) {
      return distance < 0 ?
          Float.NaN :
          BinaryCodeCache.similarity(index.getMetadata().similarityFunction, distance, index.getMetadata().dimensions);
    }

    /** The code of a float vector: {@link VectorQuantizer#quantizeToBinary}, the rule the pages are written with, packed. */
    private void encode(final float[] vector, final long[] destination) {
      final VectorQuantizationMetadata.BinaryQuantizationMetadata quantized = VectorQuantizer.quantizeToBinary(vector);
      BinaryCodeCache.pack(quantized.packed, 0, index.getMetadata().dimensions, quantized.median, destination, 0);
    }
  }

  /**
   * The vector values a search scores against: the page-backed reader, handed the index-scoped cache so a working
   * set survives across queries (issue #5412).
   * <p>
   * There is only one source, and that is what the callers rely on: {@code graphIndex} is only ever assigned a graph
   * loaded from disk or one built by a from-scratch build, and both publish the {@code ordinalMap} that describes
   * them in the same write lock - so the map a caller passes always means what the graph it scores against means,
   * the pairing issue #4581 exists to keep intact.
   */
  RandomAccessVectorValues searchVectorValues(final int[] ordinalMap) {
    final String vectorProp =
        index.vectorPropertyName();
    return ArcadePageVectorValues.forSearch(index.getDatabase(), index.getMetadata().dimensions, vectorProp, index.vectorIndex(),
        ordinalMap, index, index.searchCaches().getSearchVectorCache());
  }

  /**
   * The memory-resident PQ score function of {@code query} over {@code codes}, on the engine's scale: jvector's
   * {@link PQVectors#precomputedScoreFunctionFor} for every similarity but EUCLIDEAN, whose scores already are the engine's,
   * and {@link EuclideanPQScores#scoreFunctionFor} for that one, which scores {@code 1 / d^2} rather than jvector's saturating
   * {@code 1 / (1 + d^2)} (issue #15216). Every score it gives is read back with {@link LSMVectorIndex#scoreToDistance}.
   */
  ScoreFunction.ApproximateScoreFunction pqScoreFunction(final PQVectors codes, final VectorFloat<?> query) {
    if (index.getMetadata().similarityFunction != VectorSimilarityFunction.EUCLIDEAN)
      return codes.precomputedScoreFunctionFor(query, index.getMetadata().similarityFunction);
    return EuclideanPQScores.scoreFunctionFor(codes, query);
  }
}
