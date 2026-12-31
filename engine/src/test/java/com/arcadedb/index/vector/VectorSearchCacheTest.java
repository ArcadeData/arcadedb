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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.assertj.core.data.Offset.offset;

/**
 * Caches used by the vector search. Each nested class keeps the fixture of the regression test it was folded from.
 */
class VectorSearchCacheTest {
  /**
   * Regression for #11003: flat search cache.
   * <p>
   * Issue #11003: a search scores the graph nodes it visits on the vectors of the index-scoped {@link FlatVectorCache}, where
   * they lie, instead of materializing each one through a chain of objects. The answer must not depend on whether a vector
   * was resident: a search over a cold cache (every node read from its page and scored by the same kernel) and the same
   * search over the warm cache (every node scored in place) return the same rows with the same distances, and those
   * distances are the ones the similarity function gives the stored vectors - up to the last bit, which the Vector API's
   * lane reduction can move between a kernel the JIT has compiled and one it has not.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class FlatSearchCache {
    private static final String            DB_PATH    = "target/databases/Issue11003FlatSearchCacheTest";
    private static final int               DIMENSIONS = 24;
    private static final int               VECTORS    = 600;
    private static final int               K          = 10;
    private static final int               EF_SEARCH  = 64;
    private static final VectorTypeSupport VTS        = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

    @BeforeEach
    @AfterEach
    void cleanup() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    @ParameterizedTest
    @CsvSource({ "EUCLIDEAN, false", "COSINE, false", "DOT_PRODUCT, false", "EUCLIDEAN, true", "COSINE, true" })
    void aWarmSearchScoresInPlaceAndAnswersExactlyAsTheColdOne(final VectorSimilarityFunction function,
        final boolean storeVectorsInGraph) {
      final Random random = new Random(11003);
      final Map<RID, float[]> stored = new HashMap<>();

      try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
        final Database db = factory.create();
        try {
          db.transaction(() -> {
            final var type = db.getSchema().createDocumentType("Doc");
            type.createProperty("vector", Type.ARRAY_OF_FLOATS);
            db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
                + ", \"similarity\": \"" + function + "\", \"quantization\": \"NONE\", \"storeVectorsInGraph\": " + storeVectorsInGraph
                + " }");
          });
          db.transaction(() -> {
            for (int i = 0; i < VECTORS; i++) {
              final float[] vector = unitVector(random);
              stored.put(db.newDocument("Doc").set("vector", vector).save().getIdentity(), vector);
            }
          });

          final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
              .getIndexesOnBuckets()[0];
          // Builds the graph over every row, so the walks below are the only thing that reads vectors
          assertThat(index.findNeighborsFromVector(unitVector(random), K, EF_SEARCH)).hasSize(K);
          assertThat(index.getStats().get("graphNodeCount")).isEqualTo((long) VECTORS);

          for (int q = 0; q < 5; q++) {
            final float[] query = unitVector(random);

            // Cold: nothing resident, so every node the walk visits is read from its page, cached and scored
            final FlatVectorCache cache = index.searchCaches().getSearchVectorCache();
            cache.clear();
            final List<Pair<RID, Float>> cold = index.findNeighborsFromVector(query, K, EF_SEARCH);
            assertThat(cold).hasSize(K);
            assertThat(cache.size()).as("the cold walk fills the cache").isPositive();

            // Warm: the same walk, every node now scored where its vector lies
            cache.resetStats();
            final List<Pair<RID, Float>> warm = index.findNeighborsFromVector(query, K, EF_SEARCH);
            assertThat(cache.getMisses()).as("the warm walk materializes no vector").isZero();
            assertThat(cache.getHits()).as("the warm walk is served by the cache").isPositive();

            assertThat(warm).hasSameSizeAs(cold);
            for (int i = 0; i < cold.size(); i++) {
              assertThat(warm.get(i).getFirst()).as("row %d", i).isEqualTo(cold.get(i).getFirst());
              assertThat(warm.get(i).getSecond()).as("distance of row %d", i).isCloseTo(cold.get(i).getSecond(), within(1e-6f));
              // Derived straight from the stored vectors, not through the search's own scoring helpers,
              // so a conversion error in those helpers cannot pass this assertion.
              final float expected = distanceFromRawVectors(function, query, stored.get(cold.get(i).getFirst()));
              assertThat(cold.get(i).getSecond()).as("distance of row %d matches the stored vector", i)
                  .isCloseTo(expected, within(1e-5f));
            }
          }
        } finally {
          db.drop();
        }
      }
    }

    @ParameterizedTest
    @CsvSource({ "false", "true" })
    void aDeletedVectorLeavesTheCacheAndTheAnswers(final boolean storeVectorsInGraph) {
      final Random random = new Random(110031);
      try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
        final Database db = factory.create();
        try {
          db.transaction(() -> {
            final var type = db.getSchema().createDocumentType("Doc");
            type.createProperty("vector", Type.ARRAY_OF_FLOATS);
            db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
                + ", \"similarity\": \"EUCLIDEAN\", \"storeVectorsInGraph\": " + storeVectorsInGraph + " }");
          });
          final float[][] vectors = new float[VECTORS][];
          final RID[] rids = new RID[VECTORS];
          db.transaction(() -> {
            for (int i = 0; i < VECTORS; i++) {
              vectors[i] = unitVector(random);
              rids[i] = db.newDocument("Doc").set("vector", vectors[i]).save().getIdentity();
            }
          });

          final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
              .getIndexesOnBuckets()[0];

          // Querying with a stored vector finds that row first, and leaves its vector resident
          final List<Pair<RID, Float>> before = index.findNeighborsFromVector(vectors[42], K, EF_SEARCH);
          assertThat(before.getFirst().getFirst()).isEqualTo(rids[42]);
          final FlatVectorCache cache = index.searchCaches().getSearchVectorCache();
          final int residentBefore = cache.size();
          assertThat(residentBefore).isPositive();

          db.transaction(() -> db.deleteRecord(db.lookupByRID(rids[42], true)));
          assertThat(cache.size()).as("the deleted vector is evicted").isEqualTo(residentBefore - 1);

          final List<Pair<RID, Float>> after = index.findNeighborsFromVector(vectors[42], K, EF_SEARCH);
          assertThat(after).hasSize(K);
          assertThat(after).extracting(Pair::getFirst).doesNotContain(rids[42]);
        } finally {
          db.drop();
        }
      }
    }

    private static float[] unitVector(final Random random) {
      final float[] vector = new float[DIMENSIONS];
      double norm = 0;
      for (int i = 0; i < DIMENSIONS; i++) {
        vector[i] = (float) random.nextGaussian();
        norm += vector[i] * vector[i];
      }
      final float scale = (float) (1 / Math.sqrt(norm));
      for (int i = 0; i < DIMENSIONS; i++)
        vector[i] *= scale;
      return vector;
    }

    /**
     * The distance the search reports for {@code query} against {@code stored}, computed in double precision
     * straight from the raw vectors - deliberately not through {@link FlatVectorCache#similarity} or
     * {@link LSMVectorIndex#scoreToDistance}, so a range-dependent conversion error in those helpers cannot
     * pass the assertion that uses it. The 1e-5f tolerance on that assertion covers the float rounding of the
     * search's own pipeline, not a formula error, which would be orders of magnitude larger.
     */
    private static float distanceFromRawVectors(final VectorSimilarityFunction function, final float[] query,
        final float[] stored) {
      double dot = 0;
      double queryNorm = 0;
      double storedNorm = 0;
      double squaredDistance = 0;
      for (int i = 0; i < query.length; i++) {
        final double q = query[i];
        final double v = stored[i];
        dot += q * v;
        queryNorm += q * q;
        storedNorm += v * v;
        final double diff = q - v;
        squaredDistance += diff * diff;
      }
      return switch (function) {
        // The EUCLIDEAN score is 1/d^2, so the reported distance is the squared L2 distance itself.
        case EUCLIDEAN -> (float) squaredDistance;
        // The COSINE score is (1 + cos)/2 and the reported distance is 2 * (1 - score), i.e. 1 - cos.
        case COSINE -> (float) (1.0 - dot / Math.sqrt(queryNorm * storedNorm));
        // The DOT_PRODUCT score is (1 + dot)/2 and the reported distance is its negation.
        case DOT_PRODUCT -> (float) (-(1.0 + dot) / 2.0);
      };
    }
  }

  /**
   * Regression for #11071: search cache capacity.
   * <p>
   * Issue #11071: the search caches were sized to a power of two, and when the round-up of the id range did not fit the heap
   * budget it was rounded DOWN, so a 100,000-vector index of 1536 dimensions under a budget of about 120,000 entries got 65,536
   * slots and the ids past them evicted the ids they shared a slot with on every search. The caches now take any capacity
   * and the rule cuts a round-up that does not fit to the budget itself.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SearchCacheCapacity {
    private static final VectorTypeSupport VTS = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

    @Test
    void aBudgetThatCoversTheIdRangeButNotItsRoundUpGivesEveryIdASlot() {
      // The reporter's numbers: 100,000 ids, 6,152 bytes an entry, 25% of about 3 GB available
      final long affordable = 750_000_000L / FlatVectorCache.bytesPerVector(1536);
      assertThat(affordable).isBetween(100_000L, 131_071L);

      final int capacity = VectorSearchCaches.searchCacheCapacity(100_000, affordable, 0);
      assertThat(capacity).isGreaterThanOrEqualTo(100_000);
      assertThat((long) capacity).isLessThanOrEqualTo(affordable);
    }

    @Test
    void aBudgetThatCoversTheRoundUpTakesItForGrowth() {
      assertThat(VectorSearchCaches.searchCacheCapacity(100_000, 1_000_000, 0)).isEqualTo(131_072);
      assertThat(VectorSearchCaches.searchCacheCapacity(131_072, 1_000_000, 0)).isEqualTo(131_072);
      // The cache that covered 65,536 ids doubles when the range passes it
      assertThat(VectorSearchCaches.searchCacheCapacity(70_000, 1_000_000, 65_536)).isEqualTo(131_072);
    }

    @Test
    void aBudgetSmallerThanTheIdRangeIsUsedWholeNotHalved() {
      // Was 65,536: the power of two at or below the budget
      assertThat(VectorSearchCaches.searchCacheCapacity(200_000, 122_000, 0)).isEqualTo(122_000);
    }

    @Test
    void theCapacityNeverShrinksAndDoesNotGrowByAFewSlotsAtATime() {
      // A heap reading that moved by a few hundred entries does not start a cut cache over
      assertThat(VectorSearchCaches.searchCacheCapacity(200_000, 122_500, 122_000)).isEqualTo(122_000);
      // ... unless the growth makes the cache cover every id
      assertThat(VectorSearchCaches.searchCacheCapacity(122_300, 122_500, 122_000)).isEqualTo(122_500);
      // ... or is worth it: an eighth or more
      assertThat(VectorSearchCaches.searchCacheCapacity(300_000, 140_000, 122_000)).isEqualTo(140_000);
      // A budget that shrank keeps the cache as it is
      assertThat(VectorSearchCaches.searchCacheCapacity(300_000, 50_000, 122_000)).isEqualTo(122_000);
      // A cache that covers the range is answered as it is
      assertThat(VectorSearchCaches.searchCacheCapacity(100_000, 50_000, 122_000)).isEqualTo(122_000);
    }

    /**
     * A capacity past what the cache can hold would never be reached, and the cache rebuilt on every search for it: the wanted
     * capacity is capped at the cache's own maximum, where it stays.
     */
    @Test
    void theCapacityStaysAtTheMostTheCacheCanHold() {
      final int max = BinaryCodeCache.maxCapacity(1536);
      final long idRange = 4L * max;

      final int first = VectorSearchCaches.searchCacheCapacity(idRange, max, 0);
      assertThat(first).isEqualTo(max);
      assertThat(VectorSearchCaches.searchCacheCapacity(idRange, max, first)).isEqualTo(first);
    }

    @Test
    void aFlatCacheOfAnyCapacityKeepsEveryIdBelowItInASlotOfItsOwn() {
      final int capacity = 100;
      // 4 dimensions in chunks of 64 floats: 16 slots a chunk, the last chunk cut to the 4 slots the capacity leaves it
      final FlatVectorCache cache = new FlatVectorCache(4, capacity, 64);
      assertThat(cache.capacity()).isEqualTo(capacity);

      for (int id = 0; id < capacity; id++)
        cache.put(id, vector(id, 1f, 2f, 3f));
      assertThat(cache.size()).isEqualTo(capacity);
      for (int id = 0; id < capacity; id++)
        assertThat(cache.get(id).get(0)).isEqualTo(id);
      assertThat(cache.allocatedBytes()).isEqualTo((long) capacity * 4 * Float.BYTES);

      final VectorFloat<?> query = vector(0f, 0f, 0f, 0f);
      // The cached score is the engine's EUCLIDEAN score, so it reads back as the squared L2 distance
      // (issue #14155): (99-0)^2 + 1^2 + 2^2 + 3^2 = 9815
      assertThat(LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN,
          cache.similarity(99, FlatVectorCache.Query.of(query), VectorSimilarityFunction.EUCLIDEAN)))
          .isCloseTo(9815.0f, within(1e-3f));

      // Past the capacity an id takes the slot of the remainder: 105 that of 5
      cache.put(105, vector(105f, 0f, 0f, 0f));
      assertThat(cache.get(5)).isNull();
      assertThat(cache.get(105).get(0)).isEqualTo(105f);
      assertThat(cache.get(6).get(0)).isEqualTo(6f);
      assertThat(cache.size()).isEqualTo(capacity);
      cache.remove(105);
      assertThat(cache.size()).isEqualTo(capacity - 1);
    }

    @Test
    void aBinaryCodeCacheOfAnyCapacityKeepsEveryIdBelowItInASlotOfItsOwn() {
      final int capacity = 100;
      final BinaryCodeCache cache = new BinaryCodeCache(64, capacity);
      assertThat(cache.capacity()).isEqualTo(capacity);

      final long[] code = new long[1];
      for (int id = 0; id < capacity; id++) {
        code[0] = id;
        cache.put(id, code, 0);
      }
      assertThat(cache.size()).isEqualTo(capacity);
      final long[] zero = new long[1];
      for (int id = 0; id < capacity; id++)
        assertThat(cache.hammingDistance(id, zero)).isEqualTo(Long.bitCount(id));

      code[0] = -1L;
      cache.put(105, code, 0);
      assertThat(cache.hammingDistance(5, zero)).isEqualTo(-1);
      assertThat(cache.hammingDistance(105, zero)).isEqualTo(64);
      assertThat(cache.size()).isEqualTo(capacity);
    }

    private static VectorFloat<?> vector(final float... components) {
      return VTS.createFloatVector(components);
    }
  }

  /**
   * Regression for #8957: COMPACT INDEX clears the search vector cache.
   * <p>
   * Issue #8957: COMPACT INDEX renumbers every vector id, but the search vector cache is keyed by vector id and was left
   * populated, so a cached id answered with the vector of the record that held it before the compaction.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CompactionSearchCache extends TestHelper {
    private static final int DIMENSIONS = 16;

    private final Map<RID, float[]> vectors = new LinkedHashMap<>();

    @Test
    void searchAfterCompactionScoresTheRightVectors() {
      database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 1");
      database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
      database.command("sql",
          "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS + ", \"similarity\": \"COSINE\" }");

      final Random random = new Random(42);
      database.transaction(() -> {
        for (int i = 0; i < 2000; i++) {
          final float[] v = randomVector(random);
          vectors.put(database.newDocument("Doc").set("vector", v).save().getIdentity(), v);
        }
      });
      database.transaction(() -> {
        final List<RID> rids = new ArrayList<>(vectors.keySet());
        for (int i = 0; i < 500; i++) {
          final float[] v = randomVector(random);
          database.lookupByRID(rids.get(i), true).asDocument().modify().set("vector", v).save();
          vectors.put(rids.get(i), v);
        }
      });

      assertThatEveryQueryFindsItsOwnRecord();
      database.command("sql", "COMPACT INDEX `Doc[vector]`").close();
      assertThatEveryQueryFindsItsOwnRecord();
    }

    private void assertThatEveryQueryFindsItsOwnRecord() {
      final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[vector]")).getIndexesOnBuckets()[0];
      final List<RID> rids = new ArrayList<>(vectors.keySet());
      for (int q = 0; q < 100; q++) {
        final RID own = rids.get(q * 20);
        final float[] query = vectors.get(own);
        final List<Pair<RID, Float>> hits = index.findNeighborsFromVector(query, 5, 100);
        assertThat(hits.get(0).getFirst()).isEqualTo(own);
        for (final Pair<RID, Float> hit : hits)
          assertThat((double) hit.getSecond()).isCloseTo(cosineDistance(query, vectors.get(hit.getFirst())),
              offset(1e-4));
      }
    }

    private static float[] randomVector(final Random random) {
      final float[] v = new float[DIMENSIONS];
      for (int d = 0; d < DIMENSIONS; d++)
        v[d] = random.nextFloat() * 2 - 1;
      return v;
    }

    private static double cosineDistance(final float[] a, final float[] b) {
      double dot = 0, na = 0, nb = 0;
      for (int i = 0; i < a.length; i++) {
        dot += a[i] * b[i];
        na += a[i] * a[i];
        nb += b[i] * b[i];
      }
      return 1 - dot / Math.sqrt(na * nb);
    }
  }

  /**
   * Regression for #12391: the automatically sized search cache of every vector index planned on the whole percent of the heap
   * free when it grew, and at least 8,192 entries, so 48 bucket caches of a 3 GB heap planned on 3.4 GB and filled 2.1 GB of it.
   * The percent is now the database's: what the other indexes' caches plan on is charged first.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SearchCacheSharedBudget extends TestHelper {
    private static final int DIMENSIONS = 32;
    /** The room the budget grants the first cache (VectorSearchCaches.MIN_SEARCH_CACHE_SIZE). */
    private static final int FLOOR      = 8_192;
    /**
     * What an index holding no vector plans on, the smallest search cache, and the smallest remainder worth handing to a cache
     * past the first (VectorSearchCaches.MIN_SEARCH_CACHE_SLOTS, issue #13260).
     */
    private static final int SLOTS      = 1_024;

    // Regression: #12391
    @Test
    void theSearchCachesOfTheDatabaseShareOnePercentOfTheHeap() {
      final LSMVectorIndex[] buckets = createBucketIndexes(database, "Doc", 2, null);
      final LSMVectorIndex index = buckets[0];
      final LSMVectorIndex sibling = buckets[1];
      final long bytesPerEntry = FlatVectorCache.bytesPerVector(DIMENSIONS);

      assertThat(index.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, 0L, false))
          .as("the database's first cache keeps the floor, even with nothing free").isEqualTo(FLOOR);

      final FlatVectorCache siblingCache = sibling.searchCaches().getSearchVectorCache();
      assertThat(siblingCache).as("precondition: the other bucket's index has a search cache").isNotNull();
      final long siblingPlans = siblingCache.capacity() * bytesPerEntry;

      // 1% of what is free is what the sibling plans on, plus a useful cache
      final long available = (siblingPlans + (FLOOR + 30) * bytesPerEntry) * 100;
      assertThat(index.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, available, false))
          .as("what the other index's cache plans on is charged to the same budget").isEqualTo(FLOOR + 30);

      assertThat(index.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, (siblingPlans + 30 * bytesPerEntry) * 100, false))
          .as("a remainder under the smallest useful cache is no cache: it would only churn its slots").isZero();

      assertThat(index.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, siblingPlans * 100, false))
          .as("a budget the other caches have taken leaves this one none, not the floor").isZero();

      // The heap reading is the one of the last collection: a sibling that fills its cache after it is in no figure the budget
      // can trust, so what it holds must not be credited back as free heap (code review on PR #12392)
      final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
      final float[] vector = new float[DIMENSIONS];
      for (int id = 0; id < 4_000; id++) {
        vector[id % DIMENSIONS] = id;
        siblingCache.put(id, vts.createFloatVector(vector.clone()));
      }
      assertThat(siblingCache.allocatedBytes()).as("precondition: the sibling's cache holds vectors now").isPositive();
      assertThat(index.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, available, false))
          .as("filling the sibling's cache under the same heap reading does not grow this one's share").isEqualTo(FLOOR + 30);
    }

    // Regression: #12391
    /**
     * A BINARY index holds two search caches, the vectors and the one-bit codes: sizing one of them charges the other, and
     * only the one being sized is left out.
     */
    @Test
    void aBinaryIndexChargesItsOtherCacheToTheSameBudget() {
      final LSMVectorIndex index = createBucketIndexes(database, "Bin", 1, "BINARY")[0];
      final FlatVectorCache vectors = index.searchCaches().getSearchVectorCache();
      assertThat(vectors).as("precondition: the index has a vector cache").isNotNull();
      final long vectorsPlan = vectors.capacity() * FlatVectorCache.bytesPerVector(DIMENSIONS);
      final long bytesPerCode = BinaryCodeCache.bytesPerCode(DIMENSIONS);

      final long available = (vectorsPlan + (FLOOR + 30) * bytesPerCode) * 100;
      assertThat(index.searchCaches().affordableSearchCacheEntries(1, bytesPerCode, available, true))
          .as("the codes are charged the vector cache of the same index").isEqualTo(FLOOR + 30);
      assertThat(index.searchCaches().affordableSearchCacheEntries(1, FlatVectorCache.bytesPerVector(DIMENSIONS), 0L, false))
          .as("the vector cache being sized is not charged to itself: alone in the database, it keeps the floor")
          .isEqualTo(FLOOR);
    }

    // Regression: #12391
    /**
     * The behaviour the issue reports, through the getter every search calls: the bucket indexes of one type each used to be
     * handed the floor and the whole percent of what was free, however many of them there were.
     */
    @Test
    void theBucketIndexesOfATypeAreHandedNoMoreThanOneBudgetBetweenThem() {
      final LSMVectorIndex[] buckets = createBucketIndexes(database, "Doc", 4, null);
      final long bytesPerEntry = FlatVectorCache.bytesPerVector(DIMENSIONS);
      // two caches of an empty index (the smallest ones) and a remainder one entry short of the smallest useful cache, which
      // past the first cache is the smallest plan of an index (issue #13260), no longer the floor
      final long budget = (3L * SLOTS - 1) * bytesPerEntry;
      final long available = availableFor(budget);

      final FlatVectorCache first = buckets[0].searchCaches().getSearchVectorCache(() -> available);
      final FlatVectorCache second = buckets[1].searchCaches().getSearchVectorCache(() -> available);
      assertThat(first).as("the first cache is handed out").isNotNull();
      assertThat(first.capacity()).as("an empty index plans on the smallest cache, not on the floor").isEqualTo(SLOTS);
      assertThat(second).as("the remainder is a useful cache").isNotNull();
      assertThat(second.capacity()).isEqualTo(SLOTS);

      assertThat(buckets[2].searchCaches().getSearchVectorCache(() -> available))
          .as("what is left is under the smallest useful cache: none, not the floor and not a sliver").isNull();
      assertThat(buckets[3].searchCaches().getSearchVectorCache(() -> available)).as("and nothing for the one after").isNull();

      long planned = 0L;
      for (final LSMVectorIndex bucket : buckets)
        planned += plannedBytes(bucket);
      assertThat(planned).as("the caches of the type plan on no more than the budget").isLessThanOrEqualTo(budget);
    }

    // Regression: #12391
    /**
     * Two bucket indexes growing at once each read a budget the other was about to take. 16 threads, room for three caches.
     */
    @Test
    void bucketIndexesGrowingAtOnceDoNotTakeTheSameRoom() throws Exception {
      final int threads = 16;
      final LSMVectorIndex[] buckets = createBucketIndexes(database, "Doc", threads, null);
      // room for three caches of an empty index and a remainder one entry short of the smallest useful cache after them (the
      // smallest plan of an index since issue #13260)
      final long budget = (4L * SLOTS - 1) * FlatVectorCache.bytesPerVector(DIMENSIONS);
      final long available = availableFor(budget);

      final ExecutorService pool = Executors.newFixedThreadPool(threads);
      try {
        final CountDownLatch ready = new CountDownLatch(threads);
        final CountDownLatch go = new CountDownLatch(1);
        final List<Future<FlatVectorCache>> grown = new ArrayList<>();
        for (final LSMVectorIndex bucket : buckets)
          grown.add(pool.submit(() -> {
            ready.countDown();
            go.await();
            return bucket.searchCaches().getSearchVectorCache(() -> available);
          }));
        assertThat(ready.await(30, TimeUnit.SECONDS)).isTrue();
        go.countDown();

        int withCache = 0;
        for (final Future<FlatVectorCache> future : grown)
          if (future.get(60, TimeUnit.SECONDS) != null)
            withCache++;
        assertThat(withCache).as("room for three whole caches, and no more than that handed out").isEqualTo(3);

        long planned = 0L;
        for (final LSMVectorIndex bucket : buckets)
          planned += plannedBytes(bucket);
        assertThat(planned).isLessThanOrEqualTo(budget);
      } finally {
        pool.shutdownNow();
      }
    }

    // Regression: #12391
    /**
     * An index left with no room is asked again on every search: that must not cost a heap reading and a walk over the schema
     * each time.
     */
    @Test
    void anIndexWithNoRoomDoesNotPayForTheBudgetOnEverySearch() {
      final LSMVectorIndex[] buckets = createBucketIndexes(database, "Doc", 2, null);
      // a budget of one smallest cache: the first index takes it whole and leaves the second less than the smallest cache
      final long available = availableFor(SLOTS * FlatVectorCache.bytesPerVector(DIMENSIONS));
      assertThat(buckets[0].searchCaches().getSearchVectorCache(() -> available)).as("precondition: the first index takes the budget").isNotNull();

      final AtomicInteger readings = new AtomicInteger();
      final int searches = 1_000;
      for (int i = 0; i < searches; i++)
        assertThat(buckets[1].searchCaches().getSearchVectorCache(() -> {
          readings.incrementAndGet();
          return available;
        })).as("the budget is taken").isNull();

      // A decline is remembered for about a second, and a stop-the-world pause longer than that between two searches costs one
      // more reading: the bound is a tripwire between "once in a while" and "on every search", not a latency
      assertThat(readings.get()).as("heap readings in %d searches", searches).isPositive().isLessThan(searches / 10);
    }

    // Regression: #12391
    /**
     * The share is the database's: a second database in the same JVM is not charged for the caches of the first.
     */
    @Test
    void twoDatabasesDoNotChargeEachOther() {
      final LSMVectorIndex[] mine = createBucketIndexes(database, "Doc", 2, null);
      assertThat(mine[0].searchCaches().getSearchVectorCache(() -> 0L)).as("the first cache of this database is granted").isNotNull();
      assertThat(mine[1].searchCaches().getSearchVectorCache(() -> 0L)).as("nothing is left for the second").isNull();

      final Database other = createDatabase("target/databases/Issue12391SearchCacheSharedBudgetTestOther");
      try {
        final LSMVectorIndex first = createBucketIndexes(other, "Doc", 1, null)[0];
        final FlatVectorCache cache = first.searchCaches().getSearchVectorCache(() -> 0L);
        assertThat(cache).as("the first cache of the other database is granted too, whatever this one holds").isNotNull();
        assertThat(cache.capacity()).as("an empty index plans on the smallest cache").isEqualTo(SLOTS);
      } finally {
        other.drop();
      }
    }

    /**
     * The behaviour of issue #13242: the 16 bucket indexes of a type that hold a few hundred vectors each plan on those vectors, not
     * on the 8,192-slot floor each, so a budget of three floor caches reaches every one of them. With the floor charged to each of
     * them the last indexes were left with no cache and read every vector of their searches from the graph file.
     */
    // Regression: #13242
    @Test
    void everyBucketIndexOfATypeThatHoldsLittleGetsACache() {
      final int buckets = 16;
      final LSMVectorIndex[] indexes = createBucketIndexes(database, "Doc", buckets, null);
      final long bytesPerEntry = FlatVectorCache.bytesPerVector(DIMENSIONS);
      final long budget = 3L * FLOOR * bytesPerEntry;
      final long available = availableFor(budget);

      long planned = 0L;
      for (final LSMVectorIndex index : indexes) {
        final FlatVectorCache cache = index.searchCaches().getSearchVectorCache(() -> available);
        assertThat(cache).as("a cache for %s", index.getName()).isNotNull();
        assertThat(cache.capacity()).isEqualTo(SLOTS);
        planned += cache.capacity() * bytesPerEntry;
      }
      assertThat(planned).as("the caches of the type plan on no more than the budget").isLessThanOrEqualTo(budget);
    }

    /** An index plans on the range of the vector ids it holds, rounded up to a power of two, once that range is past the smallest cache. */
    // Regression: #13242
    @Test
    void anIndexPlansOnTheRangeOfItsOwnVectorIds() {
      assertThat(capacityAfterInserting(1_500)).as("1,500 vector ids").isEqualTo(2_048);
    }

    /** The rounding rule at the edge of the smallest cache: exactly 1,024 ids fit it, one more id needs the next power of two. */
    // Regression: #13242
    @Test
    void theCapacityRoundsUpToThePowerOfTwoAtTheEdgeOfTheSmallestCache() {
      assertThat(capacityAfterInserting(SLOTS)).as("exactly %d vector ids", SLOTS).isEqualTo(SLOTS);
    }

    // Regression: #13242
    @Test
    void oneIdPastTheSmallestCacheDoublesIt() {
      assertThat(capacityAfterInserting(SLOTS + 1)).as("%d vector ids", SLOTS + 1).isEqualTo(2 * SLOTS);
    }

    /**
     * An index is first given the smallest cache, so an index that then fills up has to grow it (issue #13242: the cache no longer
     * starts at the floor): a cache that covers the range of the vector ids is kept, and one id past it is replaced by the next
     * power of two.
     */
    // Regression: #13242
    @Test
    void theSmallestCacheGrowsAsItsIndexOutgrowsIt() {
      final LSMVectorIndex index = createBucketIndexes(database, "Doc", 1, null)[0];
      final long available = availableFor(100L * FLOOR * FlatVectorCache.bytesPerVector(DIMENSIONS));

      final FlatVectorCache smallest = index.searchCaches().getSearchVectorCache(() -> available);
      assertThat(smallest).isNotNull();
      assertThat(smallest.capacity()).as("an empty index starts on the smallest cache").isEqualTo(SLOTS);

      insertVectors(SLOTS);
      assertThat(index.searchCaches().getSearchVectorCache(() -> available)).as("a cache that covers the range is kept").isSameAs(smallest);

      insertVectors(1);
      final FlatVectorCache grown = index.searchCaches().getSearchVectorCache(() -> available);
      assertThat(grown).as("one id past the range replaces the cache").isNotSameAs(smallest);
      assertThat(grown.capacity()).isEqualTo(2 * SLOTS);
    }

    /** The capacity the only index of a type is given for the vector ids {@code ids} it holds, with room for far more than that. */
    private int capacityAfterInserting(final int ids) {
      final LSMVectorIndex index = createBucketIndexes(database, "Doc", 1, null)[0];
      insertVectors(ids);
      final long available = availableFor(100L * FLOOR * FlatVectorCache.bytesPerVector(DIMENSIONS));

      final FlatVectorCache cache = index.searchCaches().getSearchVectorCache(() -> available);
      assertThat(cache).isNotNull();
      return cache.capacity();
    }

    /** Inserts {@code ids} documents of type {@code Doc}, each with a vector of its own. */
    private void insertVectors(final int ids) {
      final float[] vector = new float[DIMENSIONS];
      database.transaction(() -> {
        for (int i = 0; i < ids; i++) {
          vector[i % DIMENSIONS] = i + 1;
          database.newDocument("Doc").set("embedding", vector.clone()).save();
        }
      });
    }

    private static LSMVectorIndex[] createBucketIndexes(final Database db, final String typeName, final int buckets,
        final String quantization) {
      db.transaction(() -> {
        db.getSchema().buildDocumentType().withName(typeName).withTotalBuckets(buckets).create()
            .createProperty("embedding", Type.ARRAY_OF_FLOATS);
        db.command("sql", "CREATE INDEX ON " + typeName + " (embedding) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
            + ", \"similarity\": \"COSINE\"" + (quantization != null ? ", \"quantization\": \"" + quantization + "\"" : "")
            + " }");
      });
      final IndexInternal[] indexes = ((TypeIndex) db.getSchema().getIndexByName(typeName + "[embedding]")).getIndexesOnBuckets();
      assertThat(indexes).hasSize(buckets);
      final LSMVectorIndex[] result = new LSMVectorIndex[buckets];
      for (int i = 0; i < buckets; i++)
        result[i] = (LSMVectorIndex) indexes[i];
      return result;
    }

    /** The smallest heap reading whose share of the percent the database is configured with affords {@code budgetBytes}. */
    private long availableFor(final long budgetBytes) {
      final int percent = Math.min(((DatabaseInternal) database).getConfiguration()
          .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT), 90);
      assertThat(percent).as("precondition: the search cache is sized from a share of the heap").isPositive();
      return (budgetBytes / percent + 1) * 100;
    }

    private static long plannedBytes(final LSMVectorIndex index) {
      final FlatVectorCache cache = index.searchCaches().getSearchVectorCache(() -> 0L);
      return cache != null ? cache.capacity() * FlatVectorCache.bytesPerVector(DIMENSIONS) : 0L;
    }
  }

  /**
   * Regression for #12544, the reverse of #12511: a search cache sized while a graph build runs on another vector index of the
   * database used to plan on the heap the build's cache had just taken, since that cache is local to the build, preloaded at
   * once and missing from the available-heap reading until a collection of the old generation. The build's cache is now
   * published while it lives and charged to the search caches, to the other builds and to the delta payload budget.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class BuildCacheChargedToSearchCaches extends TestHelper {
    private static final int DIMENSIONS = 32;
    private static final int VECTORS    = 500;
    /** The floor of the first cache (VectorSearchCaches.MIN_SEARCH_CACHE_SIZE). */
    private static final int FLOOR      = 8_192;
    /**
     * The smallest plan of an index, which the index of the build, holding vectors and no search cache yet, is owed
     * (VectorSearchCaches.MIN_SEARCH_CACHE_SLOTS, issue #13260).
     */
    private static final int SLOTS      = 1_024;

    // Regression: #12544
    @Test
    void aSearchCacheSizedDuringABuildIsChargedTheBuildCache() {
      final LSMVectorIndex[] buckets = createBucketIndexes("Doc", null);
      final LSMVectorIndex building = buckets[0];
      final LSMVectorIndex searched = buckets[1];
      fill(building, VECTORS);

      final long bytesPerEntry = FlatVectorCache.bytesPerVector(DIMENSIONS);
      final long buildPlan = VECTORS * VectorHeapBudget.bytesPerCachedVector(DIMENSIONS);
      // 1% of this reading is the build's cache plus a useful search cache
      final long available = (buildPlan + (FLOOR + 30) * bytesPerEntry) * 100;
      final long tight = buildPlan * 100;

      assertThat(searched.graphBuildCachesPlannedBytes(true)).as("no build runs yet").isZero();
      final long withNoBuild = searched.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, available, false);
      final long percentEntries = available / 100 / bytesPerEntry;
      // The 10% of slack in the lower bounds is the room for the share of the heap reading's fall that the first cache keeps back
      // for the plans owed (1% of the budget here): the bound says "most of what is left", not the reserve formula
      assertThat(withNoBuild)
          .as("with no build running, the percent is the first cache's, less the smallest plan the building index is owed")
          .isLessThanOrEqualTo(percentEntries - SLOTS).isGreaterThan((percentEntries - SLOTS) * 9 / 10);
      assertThat(searched.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, tight, false))
          .as("with no build running, the first cache keeps at least the floor").isGreaterThanOrEqualTo(FLOOR);

      final AtomicBoolean observed = new AtomicBoolean();
      final AtomicLong plannedDuringBuild = new AtomicLong();
      final AtomicLong entriesDuringBuild = new AtomicLong();
      final AtomicLong entriesWhenTight = new AtomicLong();
      final AtomicLong searchedHeapForABuild = new AtomicLong();
      final AtomicLong buildingHeapForItsBuild = new AtomicLong();
      final AtomicLong buildingHeapForDeltas = new AtomicLong();
      building.buildVectorGraphNow((phase, processed, total, accesses) -> {
        if (observed.getAndSet(true))
          return;
        plannedDuringBuild.set(searched.graphBuildCachesPlannedBytes(true));
        entriesDuringBuild.set(searched.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, available, false));
        entriesWhenTight.set(searched.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, tight, false));
        searchedHeapForABuild.set(searched.searchCaches().availableHeapNetOfSearchCaches(available));
        buildingHeapForItsBuild.set(building.searchCaches().availableHeapNetOfSearchCaches(available));
        buildingHeapForDeltas.set(building.deltaBuffer().availableHeapNetOfVectorCaches(available));
      });

      assertThat(observed.get()).as("precondition: the build reported progress while its cache was alive").isTrue();
      assertThat(plannedDuringBuild.get()).as("the build publishes what its cache plans on: one float vector per vector walked")
          .isEqualTo(buildPlan);
      // The build's cache, and the smallest plan the building index is owed, are charged
      assertThat(entriesDuringBuild.get()).as("a search cache sized during the build is charged the build's cache")
          .isLessThanOrEqualTo(FLOOR + 30 - SLOTS).isGreaterThan((FLOOR + 30 - SLOTS) * 9 / 10).isLessThan(withNoBuild);
      assertThat(entriesWhenTight.get()).as("a budget the build's cache takes whole leaves no search cache, not the floor").isZero();
      assertThat(searchedHeapForABuild.get()).as("a build sized on another index is charged the running build's cache")
          .isEqualTo(available - buildPlan);
      assertThat(buildingHeapForItsBuild.get()).as("a build is never charged its own cache").isEqualTo(available);
      assertThat(buildingHeapForDeltas.get()).as("the delta payloads are charged the build's cache, the own index's included")
          .isEqualTo(available - buildPlan);

      assertThat(searched.graphBuildCachesPlannedBytes(true)).as("the build's cache is no longer charged once the build ended")
          .isZero();
      assertThat(searched.searchCaches().affordableSearchCacheEntries(1, bytesPerEntry, available, false))
          .as("and the search cache gets back the budget it had before the build").isEqualTo(withNoBuild);
    }

    // Regression: #12544
    /**
     * A schema reload publishes a successor for every index, and the build of the predecessor may still be running and holding
     * its cache: a walk over the schema's indexes no longer finds that build, the database's ledger still does (code review on
     * PR #12555).
     */
    @Test
    void aBuildOfAnIndexASchemaReloadReplacedIsStillCharged() {
      final LSMVectorIndex[] buckets = createBucketIndexes("Doc", null);
      final LSMVectorIndex building = buckets[0];
      fill(building, VECTORS);
      final String siblingName = buckets[1].getName();
      final long buildPlan = VECTORS * VectorHeapBudget.bytesPerCachedVector(DIMENSIONS);

      final AtomicBoolean observed = new AtomicBoolean();
      final AtomicLong plannedAfterReload = new AtomicLong(-1L);
      final AtomicBoolean predecessorStillListed = new AtomicBoolean(true);
      building.buildVectorGraphNow((phase, processed, total, accesses) -> {
        if (observed.getAndSet(true))
          return;
        try {
          ((LocalSchema) database.getSchema().getEmbedded()).load(ComponentFile.MODE.READ_WRITE, true);
        } catch (final IOException e) {
          throw new UncheckedIOException(e);
        }
        final LSMVectorIndex successor = (LSMVectorIndex) database.getSchema().getIndexByName(siblingName);
        predecessorStillListed.set(Arrays.stream(database.getSchema().getIndexes()).anyMatch(index -> index == building));
        plannedAfterReload.set(successor.graphBuildCachesPlannedBytes(true));
      });

      assertThat(observed.get()).as("precondition: the build reported progress while its cache was alive").isTrue();
      assertThat(predecessorStillListed.get()).as("precondition: the reload replaced the index being built").isFalse();
      assertThat(plannedAfterReload.get()).as("the replaced index's running build is still charged").isEqualTo(buildPlan);
      assertThat(((LSMVectorIndex) database.getSchema().getIndexByName(siblingName)).graphBuildCachesPlannedBytes(true))
          .as("and released when it ends").isZero();
    }

    // Regression: #12544
    @Test
    void aFailedBuildStopsChargingItsCache() {
      final LSMVectorIndex[] buckets = createBucketIndexes("Doc", null);
      final LSMVectorIndex building = buckets[0];
      fill(building, VECTORS);

      final AtomicLong plannedDuringBuild = new AtomicLong();
      assertThatThrownBy(() -> building.buildVectorGraphNow((phase, processed, total, accesses) -> {
        plannedDuringBuild.set(buckets[1].graphBuildCachesPlannedBytes(true));
        throw new IllegalStateException("build aborted by the test");
      })).hasStackTraceContaining("build aborted by the test");

      assertThat(plannedDuringBuild.get()).as("precondition: the cache was charged while the build lived").isPositive();
      assertThat(buckets[1].graphBuildCachesPlannedBytes(true)).as("a failed build no longer charges its cache").isZero();
    }

    // Regression: #12544
    @Test
    void aBuildKeepingQuantizedRowsIsChargedTheRowsAndTheSmallFloatCache() {
      final LSMVectorIndex index = createBucketIndexes("Int8", "INT8")[0];
      final long perFloat = VectorHeapBudget.bytesPerCachedVector(DIMENSIONS);

      assertThat(index.graphBuildCachePlannedBytes(100, 0, 1_000)).as("a float cache is charged its capacity")
          .isEqualTo(100 * perFloat);
      assertThat(index.graphBuildCachePlannedBytes(5_000, 0, 1_000)).as("a float cache holds no more than the corpus")
          .isEqualTo(1_000 * perFloat);
      assertThat(index.graphBuildCachePlannedBytes(100, 400, 1_000)).as("quantized rows, and the small float cache beside them")
          .isEqualTo(400 * QuantizedBuildVectors.bytesPerVector(VectorQuantizationType.INT8, DIMENSIONS) + 64 * perFloat);
    }

    private LSMVectorIndex[] createBucketIndexes(final String typeName, final String quantization) {
      database.transaction(() -> {
        database.getSchema().buildDocumentType().withName(typeName).withTotalBuckets(2).create()
            .createProperty("embedding", Type.ARRAY_OF_FLOATS);
        database.command("sql", "CREATE INDEX ON " + typeName + " (embedding) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
            + ", \"similarity\": \"COSINE\"" + (quantization != null ? ", \"quantization\": \"" + quantization + "\"" : "")
            + " }");
      });
      final IndexInternal[] indexes = ((TypeIndex) database.getSchema().getIndexByName(typeName + "[embedding]"))
          .getIndexesOnBuckets();
      assertThat(indexes).hasSize(2);
      return new LSMVectorIndex[] { (LSMVectorIndex) indexes[0], (LSMVectorIndex) indexes[1] };
    }

    /** Writes {@code count} vectors into the bucket of {@code index} only, so the other index of the type stays empty. */
    private void fill(final LSMVectorIndex index, final int count) {
      final String bucketName = database.getSchema().getBucketById(index.getAssociatedBucketId()).getName();
      final String typeName = database.getSchema().getTypeByBucketId(index.getAssociatedBucketId()).getName();
      final Random random = new Random(12544);
      database.transaction(() -> {
        for (int i = 0; i < count; i++) {
          final float[] vector = new float[DIMENSIONS];
          for (int d = 0; d < DIMENSIONS; d++)
            vector[d] = random.nextFloat() + 0.01f;
          database.newDocument(typeName).set("embedding", vector).save(bucketName);
        }
      });
    }
  }
}
