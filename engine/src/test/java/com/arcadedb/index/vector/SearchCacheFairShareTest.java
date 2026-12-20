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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The automatically sized search caches of a database share one budget (issue #12391). Their plans used to be the range of the
 * vector ids of each index rounded up to a power of two, taken one index after the other in the order they were first searched,
 * so with two types of 16 bucket indexes the first type's caches planned on the budget and every index of the second type was
 * left with no cache (issue #13260). A plan is still that range, and when the plans together are past the budget each
 * is cut to the level of a water-filling of the budget over all of them.
 */
class SearchCacheFairShareTest extends TestHelper {
  private static final int DIMENSIONS = 32;
  /** The floor of the first cache, and the smallest cache worth publishing past the share an index is owed (VectorSearchCaches.MIN_SEARCH_CACHE_SIZE). */
  private static final int FLOOR      = 8_192;
  /** The smallest plan of an index (VectorSearchCaches.MIN_SEARCH_CACHE_SLOTS). */
  private static final int SLOTS      = 1_024;

  /**
   * Updates leave the id of the vector they replace behind in the range of ids. The cache is direct-mapped by id, so while the
   * budget affords it the plan covers the range and not only the live vectors: a plan on 1,500 live vectors left the ids past it
   * sharing the slots of the ones below, and a third of the lookups of a search missed.
   */
  @Test
  void aPlanCoversTheIdsAnUpdateLeavesBehindWhileTheBudgetAffordsThem() {
    final LSMVectorIndex index = createBucketIndexes("Doc", 1)[0];
    insert("Doc", 1_500);
    for (int round = 0; round < 3; round++)
      replaceEveryEmbedding("Doc", round + 1);
    assertThat(index.countEntries()).as("precondition: the index holds 1,500 live vectors, 4 times as many ids").isEqualTo(1_500);

    final long available = availableFor(100L * FLOOR * FlatVectorCache.bytesPerVector(DIMENSIONS));
    final FlatVectorCache cache = index.searchCaches().getSearchVectorCache(() -> available);
    assertThat(cache).isNotNull();
    assertThat(cache.capacity()).as("6,000 ids, rounded up to a power of two").isEqualTo(8_192);
  }

  /**
   * The plans of 8 indexes of 1,100 vectors are 8 x 2,048 entries, the budget affords 10,000: every index keeps a cache, as large
   * as the budget cut evenly (1,250 entries) leaves it, and they add up to the budget.
   */
  @Test
  void everyIndexIsCachedWhenTheirPlansTogetherAreOverTheBudget() {
    final LSMVectorIndex[] indexes = createBucketIndexes("Doc", 8);
    insert("Doc", 8 * 1_100);
    final long budget = 10_000L * FlatVectorCache.bytesPerVector(DIMENSIONS);
    final long available = availableFor(budget);

    long planned = 0L;
    for (final LSMVectorIndex index : indexes) {
      final FlatVectorCache cache = index.searchCaches().getSearchVectorCache(() -> available);
      assertThat(cache).as("a cache for %s", index.getName()).isNotNull();
      assertThat(cache.capacity()).as("the plan of %s covers its live vectors", index.getName()).isGreaterThanOrEqualTo(1_100);
      planned += cache.capacity() * FlatVectorCache.bytesPerVector(DIMENSIONS);
    }
    assertThat(planned).as("the plans of the type are no more than the budget").isLessThanOrEqualTo(budget);
  }

  /**
   * An index that wants less than the level keeps all it wants, however late it is sized, and the one that wants more is cut to
   * what is left of the budget: 100 vectors and 9,000 vectors, 10,000 entries.
   */
  @Test
  void aSmallIndexKeepsItsWholePlanWhenALargeOneIsCut() {
    final LSMVectorIndex small = createBucketIndexes("Small", 1)[0];
    final LSMVectorIndex large = createBucketIndexes("Large", 1)[0];
    insert("Small", 100);
    insert("Large", 9_000);
    final long available = availableFor(10_000L * FlatVectorCache.bytesPerVector(DIMENSIONS));

    final FlatVectorCache largeCache = large.searchCaches().getSearchVectorCache(() -> available);
    assertThat(largeCache).isNotNull();
    assertThat(largeCache.capacity()).as("9,000 vectors want 16,384 entries: cut to what leaves the small index its 1,024")
        .isLessThanOrEqualTo(10_000 - SLOTS);

    final FlatVectorCache smallCache = small.searchCaches().getSearchVectorCache(() -> available);
    assertThat(smallCache).as("sized after the large one").isNotNull();
    assertThat(smallCache.capacity()).isEqualTo(SLOTS);
    assertThat(largeCache.capacity() + smallCache.capacity()).isLessThanOrEqualTo(10_000);
  }

  /**
   * A database that has just been opened: the locations of the indexes are not loaded, the first search of an index does not load
   * its siblings' to count their vectors, and the budget is divided among them as if each wanted all of it.
   */
  @Test
  void aReopenedDatabaseDividesTheBudgetBeforeTheIndexesAreLoaded() {
    createBucketIndexes("Doc", 4);
    insert("Doc", 4 * 2_100);
    reopenDatabase();
    final LSMVectorIndex[] indexes = bucketIndexes("Doc", 4);
    for (final LSMVectorIndex index : indexes)
      assertThat(index.areLocationsMaterializedForTest()).as("precondition: %s is not loaded", index.getName()).isFalse();
    final long budget = 12_000L * FlatVectorCache.bytesPerVector(DIMENSIONS);
    final long available = availableFor(budget);

    long planned = 0L;
    for (final LSMVectorIndex index : indexes) {
      final FlatVectorCache cache = index.searchCaches().getSearchVectorCache(() -> available);
      assertThat(cache).as("a cache for %s", index.getName()).isNotNull();
      assertThat(cache.capacity()).as("the share of %s covers its 2,100 vectors", index.getName()).isGreaterThanOrEqualTo(2_100);
      planned += cache.capacity() * FlatVectorCache.bytesPerVector(DIMENSIONS);
    }
    assertThat(planned).isLessThanOrEqualTo(budget);
  }

  /**
   * An index that holds vectors but is not loaded counts as wanting the whole budget only when the search under way is about to
   * load it, as it does the other buckets of its own type. An unloaded index of another type may never be searched, and at the whole
   * budget it would cap every hot cache for as long as nothing loads it. A hot type of 5,000 vectors, an idle one of 100, both
   * unloaded after a reopen, a budget of 9,000 entries: the hot cache covers its ids, and the idle index is still cached when it
   * is searched.
   */
  @Test
  void anIdleTypeThatIsNotLoadedDoesNotCapTheIndexBeingSearched() {
    createBucketIndexes("Hot", 1);
    createBucketIndexes("Idle", 1);
    insert("Hot", 5_000);
    insert("Idle", 100);
    reopenDatabase();
    final LSMVectorIndex hot = bucketIndexes("Hot", 1)[0];
    final LSMVectorIndex idle = bucketIndexes("Idle", 1)[0];
    assertThat(idle.areLocationsMaterializedForTest()).as("precondition: the idle index is not loaded").isFalse();
    final long bytesPerEntry = FlatVectorCache.bytesPerVector(DIMENSIONS);
    final long budget = 9_000L * bytesPerEntry;
    final long available = availableFor(budget);

    final FlatVectorCache hotCache = hot.searchCaches().getSearchVectorCache(() -> available);
    assertThat(hotCache).isNotNull();
    assertThat(idle.areLocationsMaterializedForTest()).as("the search of the hot index did not load the idle one").isFalse();
    assertThat(hotCache.capacity()).as("the cache of the hot index covers its 5,000 vector ids").isGreaterThanOrEqualTo(5_000);

    final FlatVectorCache idleCache = idle.searchCaches().getSearchVectorCache(() -> available);
    assertThat(idleCache).as("the idle index is cached when it is searched").isNotNull();
    assertThat((hotCache.capacity() + idleCache.capacity()) * bytesPerEntry).as("the plans of the two are no more than the budget")
        .isLessThanOrEqualTo(budget);
  }

  /**
   * An index that holds no vector has nothing to cache, so it is owed no smallest plan: 32 empty bucket indexes beside an index
   * of 5,000 vectors, a budget of 9,000 entries (they would be owed 32,768 entries).
   */
  @Test
  void indexesThatHoldNoVectorAreNotOwedASmallestPlan() {
    final LSMVectorIndex hot = createBucketIndexes("Hot", 1)[0];
    createBucketIndexes("Empty", 32);
    insert("Hot", 5_000);
    final long budget = 9_000L * FlatVectorCache.bytesPerVector(DIMENSIONS);
    final long available = availableFor(budget);

    final FlatVectorCache cache = hot.searchCaches().getSearchVectorCache(() -> available);
    assertThat(cache).isNotNull();
    assertThat(cache.capacity()).as("the cache of the index that holds vectors covers its 5,000 ids").isGreaterThanOrEqualTo(5_000);
  }

  /**
   * The heap reading falls as the caches already planned fill, and the others' plans are charged whole against it: the index sized
   * next finds less than its share left. It keeps the smallest plan the indexes still to be sized are owed out of what is left
   * after the fall its own fill causes (a percent of what it plans), so that the last of them is cached too.
   */
  @Test
  void aBudgetThatFellLeavesTheLastIndexesTheirSmallestPlan() {
    final LSMVectorIndex[] indexes = createBucketIndexes("Doc", 4);
    insert("Doc", 4 * 2_100);
    final long bytesPerEntry = FlatVectorCache.bytesPerVector(DIMENSIONS);
    final long plenty = availableFor(9_000L * bytesPerEntry);

    final FlatVectorCache first = indexes[0].searchCaches().getSearchVectorCache(() -> plenty);
    final FlatVectorCache second = indexes[1].searchCaches().getSearchVectorCache(() -> plenty);
    assertThat(first).isNotNull();
    assertThat(second).isNotNull();
    final long fell = availableFor((first.capacity() + second.capacity() + 2_200L) * bytesPerEntry);

    final FlatVectorCache third = indexes[2].searchCaches().getSearchVectorCache(() -> fell);
    assertThat(third).as("what is left, past the smallest plan of the last index, is a cache").isNotNull();
    assertThat(third.capacity()).as("not more than what leaves the last index its smallest plan").isBetween(SLOTS, 2_200 - SLOTS);
    final FlatVectorCache fourth = indexes[3].searchCaches().getSearchVectorCache(() -> fell);
    assertThat(fourth).as("the last index has at least its smallest plan").isNotNull();
    assertThat(fourth.capacity()).isGreaterThanOrEqualTo(SLOTS);
  }

  /**
   * The smallest plan an index without a cache is owed is counted in bytes, whatever the index that is sized first costs per entry:
   * 64 dimensions (264 bytes an entry) first, 768 dimensions (3,080 bytes) with no cache yet, a budget of 5,500,000 bytes.
   */
  @Test
  void theFirstCacheLeavesAnIndexOfOtherDimensionsItsSmallestPlan() {
    final LSMVectorIndex narrow = createBucketIndexes("Narrow", 1, 64)[0];
    createBucketIndexes("Wide", 1, 768);
    insert("Wide", 1, 768);
    final long narrowBytes = FlatVectorCache.bytesPerVector(64);
    final long wideBytes = FlatVectorCache.bytesPerVector(768);
    final int percent = Math.min(((DatabaseInternal) database).getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT), 90);
    final long available = availableFor(5_500_000L);
    final long budget = available / 100 * percent;

    final long entries = narrow.searchCaches().affordableSearchCacheEntries(percent, narrowBytes, available, false);
    assertThat(entries).as("a cache, and not what leaves the wide index less than its 1,024 entries").isGreaterThan(SLOTS)
        .isLessThanOrEqualTo((budget - SLOTS * wideBytes) / narrowBytes);
  }

  /**
   * A BINARY index with no cache yet is owed two smallest plans, its vectors and its one-bit codes, and the first cache of the
   * database leaves both out of what it takes, after the fall of the heap reading its own fill causes: 64 dimensions sized first,
   * a BINARY index of 768 dimensions (3,080 bytes a vector, 104 a code) beside it, a budget of 5,500,000 bytes.
   */
  @Test
  void theFirstCacheLeavesABinaryIndexTheSmallestPlanOfItsVectorsAndOfItsCodes() {
    final LSMVectorIndex narrow = createBucketIndexes("Narrow", 1, 64)[0];
    createBucketIndexes("Wide", 1, 768, "BINARY");
    insert("Wide", 1, 768);
    final long narrowBytes = FlatVectorCache.bytesPerVector(64);
    final long owed = SLOTS * (FlatVectorCache.bytesPerVector(768) + BinaryCodeCache.bytesPerCode(768));
    final int percent = Math.min(((DatabaseInternal) database).getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT), 90);
    final long available = availableFor(5_500_000L);
    final long budget = available / 100 * percent;

    final long entries = narrow.searchCaches().affordableSearchCacheEntries(percent, narrowBytes, available, false);
    assertThat(entries).as("a cache, and not what leaves the BINARY index less than the smallest plan of its vectors and its codes")
        .isGreaterThan(SLOTS).isLessThanOrEqualTo((budget - owed) * 100 / (100 + percent) / narrowBytes);
  }

  /**
   * The first cache is sized, fills, and a collection counts it in the heap reading: the budget the index sized next sees is the
   * percent of what is left, and it must still be owed its smallest plan. Two indexes of 64 and 768 dimensions, the narrow one with
   * ids over a range of 16,384, a budget of 5,500,000 bytes.
   */
  @Test
  void anIndexOfOtherDimensionsStillGetsItsSmallestPlanOnceTheFirstCacheHasFilled() {
    final LSMVectorIndex narrow = createBucketIndexes("Narrow", 1, 64)[0];
    final LSMVectorIndex wide = createBucketIndexes("Wide", 1, 768)[0];
    insert("Wide", 1, 768);
    database.transaction(() -> {
      for (int i = 0; i < 9_000; i++) {
        final float[] vector = new float[64];
        vector[i % 64] = 1f + i;
        vector[(i + 1) % 64] += 1f;
        database.newDocument("Narrow").set("embedding", vector).save();
      }
    });
    final long narrowBytes = FlatVectorCache.bytesPerVector(64);
    final long available = availableFor(5_500_000L);

    final FlatVectorCache first = narrow.searchCaches().getSearchVectorCache(() -> available);
    assertThat(first).isNotNull();
    assertThat(first.capacity()).as("precondition: the narrow cache took what the budget leaves past the wide index's smallest plan")
        .isGreaterThan(SLOTS);
    // The reading once the cache has filled and a collection counted it
    final long fell = available - first.capacity() * narrowBytes;

    final FlatVectorCache second = wide.searchCaches().getSearchVectorCache(() -> fell);
    assertThat(second).as("the wide index is cached after the narrow one's cache lowered the reading").isNotNull();
    assertThat(second.capacity()).isGreaterThanOrEqualTo(SLOTS);
  }

  /** The cache an index was cut to is the one it keeps: asking again with the same reading does not rebuild it. */
  @Test
  void aCutCacheIsNotRebuiltOnEverySearch() {
    final LSMVectorIndex[] indexes = createBucketIndexes("Doc", 4);
    insert("Doc", 4 * 2_100);
    final long available = availableFor(12_000L * FlatVectorCache.bytesPerVector(DIMENSIONS));

    final FlatVectorCache first = indexes[0].searchCaches().getSearchVectorCache(() -> available);
    assertThat(first).isNotNull();
    for (int i = 0; i < 5; i++)
      assertThat(indexes[0].searchCaches().getSearchVectorCache(() -> available)).isSameAs(first);
  }

  /**
   * A cache the fair share cut below the range of its ids cannot grow, and is asked to again on every search: that must not cost a
   * heap reading and a walk over the schema's indexes each time (the walk now sorts the plans of every index).
   */
  @Test
  void aCacheCutBelowItsRangeDoesNotPayForTheFairShareOnEverySearch() {
    final LSMVectorIndex[] indexes = createBucketIndexes("Doc", 4);
    insert("Doc", 4 * 2_100);
    // A budget over the floor of the first cache (8,192 entries), shared by four indexes that each plan on 4,096: 2,050 apiece
    final long available = availableFor(8_200L * FlatVectorCache.bytesPerVector(DIMENSIONS));
    final FlatVectorCache cut = indexes[0].searchCaches().getSearchVectorCache(() -> available);
    assertThat(cut).isNotNull();
    assertThat(cut.capacity()).as("precondition: the share is under the 2,100 ids of the index").isLessThan(2_100);

    final AtomicInteger readings = new AtomicInteger();
    final int searches = 1_000;
    for (int i = 0; i < searches; i++)
      assertThat(indexes[0].searchCaches().getSearchVectorCache(() -> {
        readings.incrementAndGet();
        return available;
      })).as("the cache it was cut to is the one it keeps").isSameAs(cut);

    // A decline is remembered for about a second, and a stop-the-world pause longer than that between two searches costs one more
    // reading: the bound is a tripwire between "once in a while" and "on every search", not a latency
    assertThat(readings.get()).as("heap readings in %d searches", searches).isLessThan(searches / 10);
  }

  @Test
  void theLevelOfTheBudgetIsTheWaterFilling() {
    assertThat(VectorSearchCaches.fairShareBytes(new long[] { 100, 200, 300 }, 3, 1_000)).as("everything fits").isEqualTo(Long.MAX_VALUE);
    assertThat(VectorSearchCaches.fairShareBytes(new long[] { 100, 1_000, 1_000 }, 3, 1_000)).as("the small one keeps its 100")
        .isEqualTo(450);
    assertThat(VectorSearchCaches.fairShareBytes(new long[] { 500, 500, 500, 500 }, 4, 1_000)).isEqualTo(250);
    assertThat(VectorSearchCaches.fairShareBytes(new long[] { Long.MAX_VALUE, 100, Long.MAX_VALUE }, 3, 1_000))
        .as("a cache of an index not loaded wants the whole budget").isEqualTo(450);
    assertThat(VectorSearchCaches.fairShareBytes(new long[] { 5, 5 }, 2, 0)).as("no budget").isZero();
  }

  private LSMVectorIndex[] createBucketIndexes(final String typeName, final int buckets) {
    return createBucketIndexes(typeName, buckets, DIMENSIONS);
  }

  private LSMVectorIndex[] createBucketIndexes(final String typeName, final int buckets, final int dimensions) {
    return createBucketIndexes(typeName, buckets, dimensions, null);
  }

  private LSMVectorIndex[] createBucketIndexes(final String typeName, final int buckets, final int dimensions,
      final String quantization) {
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName(typeName).withTotalBuckets(buckets).create()
          .createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON " + typeName + " (embedding) LSM_VECTOR METADATA { \"dimensions\": " + dimensions
          + ", \"similarity\": \"COSINE\"" + (quantization != null ? ", \"quantization\": \"" + quantization + "\"" : "") + " }");
    });
    return bucketIndexes(typeName, buckets);
  }

  private LSMVectorIndex[] bucketIndexes(final String typeName, final int buckets) {
    final IndexInternal[] indexes = ((TypeIndex) database.getSchema().getIndexByName(typeName + "[embedding]")).getIndexesOnBuckets();
    assertThat(indexes).hasSize(buckets);
    final LSMVectorIndex[] result = new LSMVectorIndex[buckets];
    for (int i = 0; i < buckets; i++)
      result[i] = (LSMVectorIndex) indexes[i];
    return result;
  }

  private void insert(final String typeName, final int count) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newDocument(typeName).set("embedding", vector(i, 0)).save();
    });
  }

  /** Inserts {@code count} vectors of {@code dimensions} components into the type. */
  private void insert(final String typeName, final int count, final int dimensions) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++) {
        final float[] vector = new float[dimensions];
        vector[i % dimensions] = 1f + i;
        database.newDocument(typeName).set("embedding", vector).save();
      }
    });
  }

  /** Gives every document of the type a new embedding: the old vector id is tombstoned and a new one is minted. */
  private void replaceEveryEmbedding(final String typeName, final int round) {
    final List<MutableDocument> documents = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + typeName)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        documents.add(row.getElement().get().asDocument().modify());
      }
    }
    database.transaction(() -> {
      int i = 0;
      for (final MutableDocument document : documents)
        document.set("embedding", vector(i++, round)).save();
    });
  }

  private static float[] vector(final int seed, final int round) {
    final float[] vector = new float[DIMENSIONS];
    vector[seed % DIMENSIONS] = 1f + seed;
    vector[(seed + round + 1) % DIMENSIONS] += 1f;
    return vector;
  }

  /** The smallest heap reading whose share of the percent the database is configured with affords {@code budgetBytes}. */
  private long availableFor(final long budgetBytes) {
    final int percent = Math.min(((DatabaseInternal) database).getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_SEARCH_CACHE_MAX_HEAP_PERCENT), 90);
    assertThat(percent).as("precondition: the search cache is sized from a share of the heap").isPositive();
    return (budgetBytes / percent + 1) * 100;
  }
}
