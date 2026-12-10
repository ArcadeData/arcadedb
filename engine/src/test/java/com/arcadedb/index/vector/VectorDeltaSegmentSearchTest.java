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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntUnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.offset;

/**
 * Every vector search path reads the published delta segments (issue #13954): the plain, filtered, grouped and hybrid
 * (full-text allow-list) searches answer the brute-force top-k after the buffer was cut into segments, a vector deleted or
 * re-embedded after its segment was cut is never returned for its old self, and no row is returned twice.
 * <p>
 * The fixture builds a main graph over {@value #BASE} vectors first, then writes 3,000 more with full rebuilds disabled, so they end
 * up in segments of 300 (and the remainder in the buffer). Searches use a beam wider
 * than any one graph, so each graph walk sees every reachable node and the brute force is the exact expectation.
 */
@Tag("vector")
class VectorDeltaSegmentSearchTest {
  private static final String            DB_PATH      = "target/test-databases/VectorDeltaSegmentSearchTest";
  private static final int               DIMENSIONS   = 16;
  private static final int               BASE         = 200;
  private static final int               BATCH        = 50;
  private static final int               GROUPS       = 25;
  private static final int               EF_SEARCH    = 400;
  private static final int               K            = 10;
  private static final Duration          SETTLE       = Duration.ofMinutes(2);
  private static final VectorTypeSupport VTS          = VectorizationProvider.getInstance().getVectorTypeSupport();

  private final Map<RID, float[]> vectors = new LinkedHashMap<>();
  private final Map<RID, Integer> groupOf = new HashMap<>();
  private final Map<RID, Boolean> alpha   = new HashMap<>();
  private       DatabaseFactory   factory;
  private       Database          database;
  private       int               seed;
  private       String            type    = "Doc";
  private       int               segmented   = 3_000;
  private       int               segmentSize = 300;
  // Group of the n-th written record
  private       IntUnaryOperator  groupFn     = ordinal -> ordinal % GROUPS;
  // Vector of the n-th written record
  private       IntFunction<float[]> vectorFn = VectorDeltaSegmentSearchTest::vector;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    factory = new DatabaseFactory(DB_PATH);
    database = factory.create();
    // No full rebuild may move the written vectors into the main graph behind the test's back
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD, 1_000_000);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, 0);
    // No merge either: the tests count the segments the cuts publish and the walks of each
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS, 1_000);
    database.transaction(() -> {
      final var type = database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create();
      type.createProperty("embedding", Type.ARRAY_OF_FLOATS);
      type.createProperty("grp", Type.INTEGER);
      type.createProperty("text", Type.STRING);
      database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"maxConnections\": 16, \"beamWidth\": 100}");
      database.command("sql", "CREATE INDEX ON Doc (text) FULL_TEXT");
    });
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  @Test
  void plainSearchFindsSegmentVectors() {
    final LSMVectorIndex index = loadIntoSegments();
    final Set<RID> inSegments = segmentRids(index);

    int segmentRowsReturned = 0;
    for (int q = 0; q < 20; q++) {
      final float[] query = vector(1_000_000 + q);
      final List<RID> expected = bruteForce(query, K, null);
      final List<Pair<RID, Float>> found = index.findNeighborsFromVector(query, K, EF_SEARCH);
      assertThat(ridsOf(found)).as("query %d", q).containsExactlyInAnyOrderElementsOf(expected);
      for (final Pair<RID, Float> row : found)
        if (inSegments.contains(row.getFirst()))
          segmentRowsReturned++;
    }
    assertThat(segmentRowsReturned).as("rows answered from segments").isGreaterThan(0);
    assertThat(stat(index, "segmentSearches")).as("searches that read the segments").isGreaterThan(0L);
  }

  /**
   * The pre-filter plan held to 1% of the index, below the 200 members: the search walks the graphs with the allow-list, the segments
   * included.
   */
  @Test
  void filteredSearchFindsSegmentVectors() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0.01f);
    filteredSearch(false);
  }

  /** The same allow-list with the pre-filter plan allowed up to the whole index: the plan scores its members directly. */
  @Test
  void filteredSearchByThePreFilterPlanFindsSegmentVectors() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 1.0f);
    filteredSearch(true);
  }

  private void filteredSearch(final boolean preFilterPlan) {
    // Written with cuts off, so the first answer comes from the buffer
    final LSMVectorIndex index = load();
    final Set<RID> allowed = allowList();

    final List<List<RID>> before = new ArrayList<>();
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(2_000_000 + q);
      final List<RID> found = ridsOf(index.findNeighborsFromVector(query, K, EF_SEARCH, allowed));
      assertThat(found).as("query %d before the cut", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, allowed));
      before.add(found);
    }

    cut(index);
    final Set<RID> inSegments = segmentRids(index);
    final Set<RID> allowedInSegments = new HashSet<>(allowed);
    allowedInSegments.retainAll(inSegments);
    assertThat(allowedInSegments).as("allowed records now held by segments").hasSizeGreaterThanOrEqualTo(90);

    final long searchesBefore = stat(index, "segmentSearches");
    final long preFilterBefore = stat(index, "preFilterSearches");
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(2_000_000 + q);
      final List<RID> found = ridsOf(index.findNeighborsFromVector(query, K, EF_SEARCH, allowed));
      assertThat(found).as("query %d after the cut", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, allowed));
      assertThat(found).as("query %d: the same rows as before the cut", q).containsExactlyInAnyOrderElementsOf(before.get(q));
    }
    assertThat(stat(index, "segmentSearches") - searchesBefore).as("filtered searches that read the segments").isEqualTo(10L);
    assertThat(stat(index, "preFilterSearches") - preFilterBefore).as("searches answered by the pre-filter plan")
        .isEqualTo(preFilterPlan ? 10L : 0L);
  }

  @Test
  void groupedSearchByThePreFilterPlanFindsSegmentVectors() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 1.0f);
    final LSMVectorIndex index = loadIntoSegments();
    final Set<RID> allowed = allowList();
    final long searchesBefore = stat(index, "segmentSearches");
    final long preFilterBefore = stat(index, "preFilterSearches");

    for (int q = 0; q < 10; q++) {
      final float[] query = vector(8_000_000 + q);
      final List<RID> found = ridsOf(index.findNeighborsFromVectorGrouped(query, 5, 2, EF_SEARCH, allowed, groupOf::get));
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForceGrouped(query, 5, 2, allowed));
    }
    assertThat(stat(index, "segmentSearches") - searchesBefore).as("grouped searches that read the segments").isEqualTo(10L);
    assertThat(stat(index, "preFilterSearches") - preFilterBefore).as("searches answered by the pre-filter plan").isEqualTo(10L);
  }

  /** 200 records: 100 of the main graph and 100 of the ones written after it, which the segments hold once cut. */
  private Set<RID> allowList() {
    final List<RID> written = new ArrayList<>(vectors.keySet());
    final Set<RID> allowed = new HashSet<>();
    final Random random = new Random(7);
    while (allowed.size() < 100)
      allowed.add(written.get(random.nextInt(BASE)));
    while (allowed.size() < 200)
      allowed.add(written.get(BASE + random.nextInt(segmented)));
    return allowed;
  }

  @Test
  void groupedSearchFindsSegmentVectors() {
    final LSMVectorIndex index = loadIntoSegments();
    final long searchesBefore = stat(index, "segmentSearches");
    final long mergingBefore = stat(index, "groupedSearchesMergingDelta");

    for (int q = 0; q < 10; q++) {
      final float[] query = vector(3_000_000 + q);
      final List<RID> found = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT expand(`vector.neighbors`('Doc[embedding]', ?, 5, { groupBy: 'grp', groupSize: 3, efSearch: " + EF_SEARCH
              + " }))", (Object) query)) {
        while (rs.hasNext())
          found.add(rs.next().getIdentity().get());
      }
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForceGrouped(query, 5, 3, null));
    }
    assertThat(stat(index, "segmentSearches") - searchesBefore).as("grouped searches that read the segments").isGreaterThan(0L);
    assertThat(stat(index, "groupedSearchesMergingDelta") - mergingBefore).as("grouped searches that merged buffer or segment rows")
        .isGreaterThan(0L);
  }

  @Test
  void hybridSearchFindsSegmentVectors() {
    final LSMVectorIndex index = loadIntoSegments();
    final Set<RID> alphaRids = new HashSet<>();
    for (final Map.Entry<RID, Boolean> e : alpha.entrySet())
      if (e.getValue())
        alphaRids.add(e.getKey());
    final long searchesBefore = stat(index, "segmentSearches");

    for (int q = 0; q < 10; q++) {
      final float[] query = vector(4_000_000 + q);
      final List<RID> found = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", """
          SELECT expand(`vector.neighbors`('Doc[embedding]', ?, 10, { efSearch: 400,
          filter: (SELECT @rid FROM Doc WHERE SEARCH_INDEX('Doc[text]', 'alpha') = true).@rid }))""", (Object) query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          found.add(row.getIdentity().get());
        }
      }
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, alphaRids));
    }
    assertThat(stat(index, "segmentSearches") - searchesBefore).as("hybrid searches that read the segments").isEqualTo(10L);
  }

  /**
   * The PQ search: re-ranked, every row is exact and the answer is the brute-force one; on the PQ scores alone the segment rows are
   * re-scored on the PQ scale with the buffer rows, so the answer is approximate but still holds segment rows and no row twice.
   */
  @Test
  void approximateSearchFindsSegmentVectors() {
    type = "DocPq";
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName(type).withTotalBuckets(1).create().createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON " + type + " (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"quantization\": \"PRODUCT\", \"pqClusters\": 32, \"maxConnections\": 16, "
          + "\"beamWidth\": 100}");
    });
    final LSMVectorIndex index = loadIntoSegments();
    assertThat(index.isPQSearchAvailable()).as("the scenario needs a trained codebook").isTrue();
    final Set<RID> inSegments = segmentRids(index);
    final long searchesBefore = stat(index, "segmentSearches");

    int segmentRowsReturned = 0;
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(9_000_000 + q);
      final List<RID> reranked = ridsOf(index.findNeighborsFromVectorApproximate(query, K, EF_SEARCH, 4, null,
          WorkGuard.forCommandDeadline(null)));
      assertThat(reranked).as("query %d, re-ranked", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, null));

      final List<RID> pqOnly = ridsOf(index.findNeighborsFromVectorApproximate(query, K, EF_SEARCH, 0, null,
          WorkGuard.forCommandDeadline(null)));
      assertThat(pqOnly).as("query %d, PQ scores alone", q).hasSize(K).doesNotHaveDuplicates();
      for (final RID rid : pqOnly)
        if (inSegments.contains(rid))
          segmentRowsReturned++;
    }
    assertThat(segmentRowsReturned).as("rows the PQ-scored answers took from segments").isGreaterThan(0);
    assertThat(stat(index, "segmentSearches") - searchesBefore).as("PQ searches that read the segments").isEqualTo(20L);
  }

  @Test
  void deletedAfterCutIsNeverReturned() {
    final LSMVectorIndex index = loadIntoSegments();
    final List<RID> deleted = new ArrayList<>(segmentRids(index)).subList(0, 50);
    database.transaction(() -> {
      for (final RID rid : deleted)
        database.deleteRecord(rid.asDocument());
    });
    final Set<RID> gone = new HashSet<>(deleted);
    final List<float[]> deletedVectors = new ArrayList<>();
    for (final RID rid : deleted)
      deletedVectors.add(vectors.remove(rid));

    for (int q = 0; q < deletedVectors.size(); q++) {
      final float[] query = deletedVectors.get(q);
      final List<RID> found = ridsOf(index.findNeighborsFromVector(query, K, EF_SEARCH));
      assertThat(found).as("query by the vector of deleted record %d", q).doesNotContainAnyElementsOf(gone);
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, null));
    }

    final List<RID> everything = ridsOf(index.findNeighborsFromVector(vector(5_000_000), vectors.size() + 100, EF_SEARCH));
    assertThat(everything).as("an exhaustive search").doesNotContainAnyElementsOf(gone).doesNotHaveDuplicates()
        .containsExactlyInAnyOrderElementsOf(vectors.keySet());
  }

  @Test
  void reEmbeddedAfterCutReturnsOnlyTheNewVector() {
    final LSMVectorIndex index = loadIntoSegments();
    final List<RID> reEmbedded = new ArrayList<>(segmentRids(index)).subList(0, 50);
    final Map<RID, float[]> oldVectors = new HashMap<>();
    database.transaction(() -> {
      for (int i = 0; i < reEmbedded.size(); i++) {
        final RID rid = reEmbedded.get(i);
        final float[] fresh = vector(6_000_000 + i);
        final MutableDocument doc = rid.asDocument().modify();
        doc.set("embedding", fresh).save();
        oldVectors.put(rid, vectors.put(rid, fresh));
      }
    });

    for (final RID rid : reEmbedded) {
      // By the new vector: the record answers once, at its new vector's distance
      final float[] fresh = vectors.get(rid);
      final List<Pair<RID, Float>> byNew = index.findNeighborsFromVector(fresh, K, EF_SEARCH);
      assertThat(ridsOf(byNew)).as("query by the new vector of %s", rid).doesNotHaveDuplicates()
          .containsExactlyInAnyOrderElementsOf(bruteForce(fresh, K, null));
      assertOnceAtDistance(byNew, rid, distance(fresh, fresh));

      // By the old vector: at most once, and then at the distance of its new vector
      final float[] old = oldVectors.get(rid);
      final List<Pair<RID, Float>> byOld = index.findNeighborsFromVector(old, K, EF_SEARCH);
      assertThat(ridsOf(byOld)).as("query by the old vector of %s", rid).doesNotHaveDuplicates()
          .containsExactlyInAnyOrderElementsOf(bruteForce(old, K, null));
      for (final Pair<RID, Float> row : byOld)
        if (row.getFirst().equals(rid))
          assertThat(row.getSecond()).as("distance of %s by its old vector", rid).isCloseTo(distance(old, fresh),
              offset(1e-4f));
    }
  }

  /**
   * Inside the transaction that re-embeds a record, its committed vector is still live in the location index: only the overlay says it
   * is superseded, so the segment walk has to ask it too, as the main graph walk does.
   */
  @Test
  void reEmbeddedInTheOpenTransactionHidesItsSegmentRow() {
    final LSMVectorIndex index = loadIntoSegments();
    final RID rid = segmentRids(index).iterator().next();
    final float[] old = vectors.get(rid);
    final float[] fresh = vector(10_000_000);
    database.transaction(() -> {
      rid.asDocument().modify().set("embedding", fresh).save();
      final List<Pair<RID, Float>> byOld = index.findNeighborsFromVector(old, K, EF_SEARCH);
      assertThat(ridsOf(byOld)).as("query by the old vector inside the transaction").doesNotHaveDuplicates();
      for (final Pair<RID, Float> row : byOld)
        if (row.getFirst().equals(rid))
          assertThat(row.getSecond()).as("distance of %s by its old vector", rid).isCloseTo(distance(old, fresh), offset(1e-4f));
      assertOnceAtDistance(index.findNeighborsFromVector(fresh, K, EF_SEARCH), rid, distance(fresh, fresh));
    });
  }

  /**
   * Segments larger than the beam, and an allow-list of about 1% of the rows, most of them in segments: the answer is the brute force
   * within the allow-list, as the buffer scan gave it before the cut.
   */
  @Test
  void selectiveAllowListOverLargeSegmentsFindsEveryMember() {
    segmented = 6_000;
    segmentSize = 2_000;
    final LSMVectorIndex index = load();
    final List<RID> written = new ArrayList<>(vectors.keySet());
    final Set<RID> allowed = new HashSet<>();
    final Random random = new Random(11);
    while (allowed.size() < 10)
      allowed.add(written.get(random.nextInt(BASE)));
    while (allowed.size() < 60)
      allowed.add(written.get(BASE + random.nextInt(segmented)));

    final List<List<RID>> before = new ArrayList<>();
    for (int q = 0; q < 20; q++)
      before.add(ridsOf(index.findNeighborsFromVector(vector(11_000_000 + q), K, K, allowed)));
    cut(index);
    final long preFilterBefore = stat(index, "preFilterSearches");
    for (int q = 0; q < 20; q++) {
      final float[] query = vector(11_000_000 + q);
      final List<RID> found = ridsOf(index.findNeighborsFromVector(query, K, K, allowed));
      assertThat(found).as("query %d after the cut", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, allowed));
      assertThat(found).as("query %d: the rows the buffer scan gave before the cut", q).containsExactlyInAnyOrderElementsOf(before.get(q));
    }
    // 60 members are selective next to the 6,200 vectors of the graph and the segments: the plan scores them member by member
    assertThat(stat(index, "preFilterSearches") - preFilterBefore).as("searches answered by the pre-filter plan").isEqualTo(20L);
  }

  /**
   * Segments larger than the beam and one group holding 98% of the rows: the nearest rows of the other groups sit deeper in a segment
   * than one beam, and the grouped search still offers them, as it offers the main graph's beyond its first pass. A rare group of
   * three rows, all in segments, is asked for too (the limit is every group there is): the main graph runs dry long before it, so
   * only a scan of what the segment walks did not reach finds it, as the scan of the buffer found it before the cut.
   */
  @Test
  void dominantGroupOverLargeSegmentsMatchesBruteForce() {
    segmented = 6_000;
    segmentSize = 2_000;
    final Set<Integer> rare = Set.of(1_001, 3_001, 5_001);
    groupFn = ordinal -> rare.contains(ordinal) ? 5 : ordinal % 50 == 0 ? 1 + (ordinal / 50) % 4 : 0;
    final LSMVectorIndex index = loadIntoSegments();
    for (int q = 0; q < 20; q++) {
      final float[] query = vector(12_000_000 + q);
      final List<RID> found = ridsOf(index.findNeighborsFromVectorGrouped(query, 3, 2, 50, null, groupOf::get));
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForceGrouped(query, 3, 2, null));

      final List<RID> everyGroup = ridsOf(index.findNeighborsFromVectorGrouped(query, 6, 2, 50, null, groupOf::get));
      final List<RID> expected = bruteForceGrouped(query, 6, 2, null);
      assertThat(expected).as("the brute force holds the rare group").anyMatch(rid -> groupOf.get(rid) == 5);
      assertThat(everyGroup).as("query %d, every group", q).containsExactlyInAnyOrderElementsOf(expected);
    }
  }

  /**
   * A grouped walk restricted to the rows written after the main graph: the graph walk accepts nothing and runs dry at once, so the
   * groups the first segment walks leave open, the rare one among them, are filled by a scan of what those walks did not reach, as
   * the buffer's scan filled them before the cut.
   */
  @Test
  void groupedWalkThatRunsDryScansTheRestOfTheSegments() {
    segmented = 6_000;
    segmentSize = 2_000;
    // Low enough that 6,000 members take neither the pre-filter plan nor the member read of the segments: the walks answer
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0.01f);
    final Set<Integer> rare = Set.of(1_001, 3_001, 5_001);
    groupFn = ordinal -> rare.contains(ordinal) ? 5 : ordinal % 50 == 0 ? 1 + (ordinal / 50) % 4 : 0;
    final LSMVectorIndex index = loadIntoSegments();
    final List<RID> written = new ArrayList<>(vectors.keySet());
    final Set<RID> allowed = new HashSet<>(written.subList(BASE, written.size()));
    final long readsBefore = stat(index, "segmentMemberReads");
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(16_000_000 + q);
      final List<RID> expected = bruteForceGrouped(query, 6, 2, allowed);
      assertThat(expected).as("the brute force holds the rare group").anyMatch(rid -> groupOf.get(rid) == 5);
      assertThat(ridsOf(index.findNeighborsFromVectorGrouped(query, 6, 2, 50, allowed, groupOf::get))).as("query %d", q)
          .containsExactlyInAnyOrderElementsOf(expected);
    }
    assertThat(stat(index, "segmentMemberReads") - readsBefore).as("member reads").isZero();
  }

  /**
   * A BINARY index walks its graph on one-bit codes, and under EUCLIDEAN with vectors of different lengths their similarity is on
   * nothing like the scale of the exact one. The segments have to be walked, deepened and scanned on the codes too, or the depth a
   * graph candidate asks for is measured in the wrong unit: walked on the exact scale here, no segment was ever walked deeper than
   * its first pass, and every row past it reached the cap only after the last graph candidate.
   * <p>
   * The answer cannot be compared row for row with the one the buffer gave before the cut: the buffer is scored whole on the codes,
   * a segment is walked on them, and a walk on one-bit codes of a graph built on the exact vectors is approximate. What is pinned is
   * that the segments are deepened on the codes' scale, and that the answer holds every group and reports exact distances.
   */
  @Test
  void binaryGroupedSearchWalksTheSegmentsOnTheCodesScale() {
    segmented = 6_000;
    segmentSize = 2_000;
    type = "DocBin";
    final Set<Integer> rare = Set.of(1_001, 3_001, 5_001);
    groupFn = ordinal -> rare.contains(ordinal) ? 5 : ordinal % 50 == 0 ? 1 + (ordinal / 50) % 4 : 0;
    vectorFn = ordinal -> {
      final float[] v = vector(ordinal);
      final float scale = 1 + ordinal % 7;
      for (int i = 0; i < v.length; i++)
        v[i] *= scale;
      return v;
    };
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName(type).withTotalBuckets(1).create().createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON " + type + " (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"EUCLIDEAN\", \"quantization\": \"BINARY\", \"maxConnections\": 16, \"beamWidth\": 100}");
    });
    final LSMVectorIndex index = loadIntoSegments();
    final long segmentCount = index.getSegmentCountForTest();
    int deepened = 0;
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(17_000_000 + q);
      final long walksBefore = stat(index, "segmentWalks");
      final List<Pair<RID, Float>> found = index.findNeighborsFromVectorGrouped(query, 6, 2, 50, null, groupOf::get);
      if (stat(index, "segmentWalks") - walksBefore > segmentCount)
        deepened++;
      final Set<Integer> groups = new HashSet<>();
      for (final Pair<RID, Float> row : found) {
        groups.add(groupOf.get(row.getFirst()));
        assertThat(row.getSecond()).as("query %d: the exact distance of %s", q, row.getFirst())
            .isCloseTo(euclideanDistance(query, vectors.get(row.getFirst())), offset(1e-3f));
      }
      assertThat(groups).as("query %d: every group, the rare one only segments hold included", q).hasSize(6);
    }
    assertThat(deepened).as("queries that walked a segment past its first pass, on the codes' scale").isGreaterThan(0);
  }

  private static float euclideanDistance(final float[] a, final float[] b) {
    return LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.EUCLIDEAN,
        FlatVectorCache.similarity(VectorSimilarityFunction.EUCLIDEAN, VTS.createFloatVector(a), VTS.createFloatVector(b)));
  }

  /**
   * The walks and the scan of the segments honour the query's deadline, as the scan of the buffer they replace does: a grouped
   * query whose deadline passes while the segments are walked ends with the timeout instead of scanning them to the end.
   */
  @Test
  void groupedSegmentScanHonoursTheDeadline() {
    segmented = 6_000;
    segmentSize = 2_000;
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0.01f);
    final LSMVectorIndex index = loadIntoSegments();
    final List<RID> written = new ArrayList<>(vectors.keySet());
    final Set<RID> members = new HashSet<>(written.subList(BASE, written.size()));
    // The deadline is the guard's own, fixed when the query starts. A stall of the JVM (#6260) longer than it before the scan is
    // reached makes an earlier step time out, rightly, and proves nothing about the scan: that attempt is run again with a fresh
    // deadline, a few times at most, rather than failed
    AtomicBoolean slept = null;
    Throwable thrown = null;
    for (int attempt = 0; attempt < 5; attempt++) {
      final AtomicBoolean asked = new AtomicBoolean();
      final long deadline = System.currentTimeMillis() + 3_000;
      // The allow-list of the rows written after the main graph, which the graph walk accepts none of: it runs dry at once and the
      // segments are scanned. The first time the scan of what the walks did not reach asks about a row, the thread sleeps until the
      // deadline has passed, by the clock and not by a fixed sleep, so the rest of that scan is past it whatever the sleep was delayed
      // by. Armed in the scan only: the walks check the deadline too, and a timeout they raised would prove nothing about the scan
      final Set<RID> allowed = new HashSet<>(members) {
        @Override
        public boolean contains(final Object o) {
          final boolean member = super.contains(o);
          if (member && !asked.get() && inTheScan() && asked.compareAndSet(false, true))
            try {
              long left;
              while ((left = deadline + 100 - System.currentTimeMillis()) > 0)
                Thread.sleep(left);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          return member;
        }
      };
      final WorkGuard guard = WorkGuard.forDeadline("segment scan test", deadline);
      slept = asked;
      thrown = catchThrowable(() -> index.findNeighborsFromVectorGrouped(vector(18_000_000), 6, 2, 50, allowed, groupOf::get, guard));
      if (asked.get())
        break;
      // Retried only for the case above, a deadline timeout raised before the scan was reached: any other outcome (no failure, or
      // another exception) fails at once instead of being overwritten by a later attempt
      assertThat(rootTimeout(thrown)).as("the outcome of an attempt that never reached the scan: " + thrown).isNotNull();
    }
    assertThat(slept.get()).as("a segment row was asked about by the scan, in one of the attempts").isTrue();
    assertThat(thrown).as("the query").isNotNull();
    Throwable cause = thrown;
    while (cause.getCause() != null && !(cause instanceof TimeoutException))
      cause = cause.getCause();
    assertThat(cause).as("the root of " + thrown).isInstanceOf(TimeoutException.class);
    assertThat(cause.getStackTrace()).as("frames of the timeout").anyMatch(frame -> frame.getMethodName().equals("drainRest"));
  }

  /** The {@link TimeoutException} at the root of {@code thrown}'s cause chain, or {@code null}. */
  private static TimeoutException rootTimeout(final Throwable thrown) {
    Throwable cause = thrown;
    while (cause != null && !(cause instanceof TimeoutException))
      cause = cause.getCause();
    return (TimeoutException) cause;
  }

  private static boolean inTheScan() {
    return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals("drainRest")));
  }

  /**
   * A restricted search with a distance bound, for a group the main graph does not hold: the main walk offers only rows the cap turns
   * away, so it never deepens the segments, and it stops at the bound. The group's rows inside the bound that the segments' first
   * walks did not reach are still offered, as the buffer's scan offered every one of them before the cut.
   * <p>
   * A segment walk is approximate, so the answer is not held row for row to the brute force: it must be full (the walks stopped at
   * their first beam left it at 6 of 10), every row of the group and inside the bound, and its recall over all the queries high.
   */
  @Test
  void aRestrictedSearchStoppedByItsBoundOffersEverySegmentRowInsideIt() {
    segmented = 6_000;
    segmentSize = 2_000;
    groupFn = ordinal -> ordinal >= BASE && ordinal % 25 == 0 ? 1 : 0;
    final LSMVectorIndex index = loadIntoSegments();
    final List<RID> written = new ArrayList<>(vectors.keySet());
    int checked = 0;
    int hits = 0;
    int expectedRows = 0;
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(21_000_000 + q);
      // The bound at the 20th nearest row of the main graph: its first pass (a beam of 50) reaches past it, the second starts past it
      final List<Float> mainDistances = new ArrayList<>();
      for (int i = 0; i < BASE; i++)
        mainDistances.add(distance(query, vectors.get(written.get(i))));
      mainDistances.sort(Comparator.naturalOrder());
      final float maxDistance = mainDistances.get(19);

      final List<Pair<RID, Float>> inBound = new ArrayList<>();
      for (final Map.Entry<RID, float[]> e : vectors.entrySet())
        if (groupOf.get(e.getKey()) == 1) {
          final float d = distance(query, e.getValue());
          if (d < maxDistance)
            inBound.add(new Pair<>(e.getKey(), d));
        }
      inBound.sort(Comparator.comparing(Pair::getSecond));
      final List<RID> expected = ridsOf(inBound.subList(0, Math.min(10, inBound.size())));
      if (expected.size() < 4)
        continue;
      checked++;
      final List<Pair<RID, Float>> rows = index.findNeighborsFromVectorForGroups(query, Set.of(1), 10, 50, null, groupOf::get,
          maxDistance);
      assertThat(rows).as("query %d, bound %f: as many rows as the group holds inside it, up to 10", q, maxDistance)
          .hasSize(expected.size());
      // One row per RID: a duplicate in place of a missed row would pass the size check and cost the recall below almost nothing
      assertThat(ridsOf(rows)).as("query %d: rows of the answer", q).doesNotHaveDuplicates();
      for (final Pair<RID, Float> row : rows) {
        assertThat(groupOf.get(row.getFirst())).as("query %d: group of %s", q, row.getFirst()).isEqualTo(1);
        assertThat(row.getSecond()).as("query %d: distance of %s", q, row.getFirst()).isLessThan(maxDistance);
      }
      for (final RID rid : new HashSet<>(ridsOf(rows)))
        if (expected.contains(rid))
          hits++;
      expectedRows += expected.size();
    }
    assertThat(checked).as("queries with enough rows of the group inside the bound").isGreaterThan(5);
    assertThat(hits / (double) expectedRows).as("recall of the group's nearest rows inside the bound").isGreaterThanOrEqualTo(0.9);
  }

  /**
   * A dominant group's candidates stream through the graph walk long after its group is full: the main graph holds that group only,
   * so every candidate it offers after the first two is turned away by the cap. They take no slot, so they do not walk the segments
   * deeper: each segment is walked once, and the second group comes from the segments' first walks and the final scan.
   */
  @Test
  void fullGroupCandidatesDoNotDeepenTheSegments() {
    segmented = 6_000;
    segmentSize = 2_000;
    groupFn = ordinal -> ordinal >= BASE && ordinal % 50 == 0 ? 1 + (ordinal / 50) % 4 : 0;
    final LSMVectorIndex index = loadIntoSegments();
    final long segmentCount = index.getSegmentCountForTest();
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(19_000_000 + q);
      final long walksBefore = stat(index, "segmentWalks");
      final List<RID> found = ridsOf(index.findNeighborsFromVectorGrouped(query, 2, 2, 50, null, groupOf::get));
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForceGrouped(query, 2, 2, null));
      assertThat(stat(index, "segmentWalks") - walksBefore).as("segment walks of query %d", q).isEqualTo(segmentCount);
    }
  }

  /**
   * Groups that cannot all fill: a graph walk stopped by its candidate budget leaves the answer short for want of efSearch, and one
   * that ran dry, with the segments scanned to the end, short because the groups do not exist.
   */
  @Test
  void aShortGroupedAnswerIsAttributedToTheBudgetOrToTheData() {
    segmented = 6_000;
    segmentSize = 2_000;
    final Set<Integer> rare = Set.of(1_001, 3_001, 5_001);
    groupFn = ordinal -> rare.contains(ordinal) ? 5 : ordinal % 50 == 0 ? 1 + (ordinal / 50) % 4 : 0;
    final LSMVectorIndex index = loadIntoSegments();
    final float[] query = vector(20_000_000);

    // 10 groups of 1 and efSearch 10: a candidate budget of 160 nodes, short of the 200 of the main graph
    long shortBefore = stat(index, "groupedSearchesShortOfLimit");
    long unavailableBefore = stat(index, "groupedSearchesGroupsUnavailable");
    assertThat(index.findNeighborsFromVectorGrouped(query, 10, 1, 10, null, groupOf::get)).isNotEmpty();
    assertThat(stat(index, "groupedSearchesShortOfLimit") - shortBefore).as("short for want of efSearch").isEqualTo(1L);
    assertThat(stat(index, "groupedSearchesGroupsUnavailable") - unavailableBefore).as("short for want of groups").isZero();

    // efSearch 400: the main walk runs dry, the segments are scanned, and every one of the 6 groups is in the answer
    shortBefore = stat(index, "groupedSearchesShortOfLimit");
    unavailableBefore = stat(index, "groupedSearchesGroupsUnavailable");
    final List<RID> found = ridsOf(index.findNeighborsFromVectorGrouped(query, 10, 2, 400, null, groupOf::get));
    assertThat(found).containsExactlyInAnyOrderElementsOf(bruteForceGrouped(query, 10, 2, null));
    assertThat(stat(index, "groupedSearchesShortOfLimit") - shortBefore).as("short for want of efSearch").isZero();
    assertThat(stat(index, "groupedSearchesGroupsUnavailable") - unavailableBefore).as("short for want of groups").isEqualTo(1L);
  }

  /**
   * A grouped query whose groups fill in the first pass walks each segment once, at the beam of that pass (400, a fifth of a segment):
   * segments cost a grouped query what the main graph costs it, not a walk to the depth of every pass it might have needed.
   */
  @Test
  void groupedQueryFilledInOnePassWalksEachSegmentOnce() {
    segmented = 6_000;
    segmentSize = 2_000;
    final LSMVectorIndex index = loadIntoSegments();
    final long segmentCount = index.getSegmentCountForTest();
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(14_000_000 + q);
      final long walksBefore = stat(index, "segmentWalks");
      final long rowsBefore = stat(index, "segmentHits");
      final List<RID> found = ridsOf(index.findNeighborsFromVectorGrouped(query, 5, 2, 400, null, groupOf::get));
      assertThat(found).as("query %d", q).containsExactlyInAnyOrderElementsOf(bruteForceGrouped(query, 5, 2, null));
      assertThat(stat(index, "segmentWalks") - walksBefore).as("segment walks of query %d", q).isEqualTo(segmentCount);
      assertThat(stat(index, "segmentHits") - rowsBefore).as("segment rows offered to query %d", q).isLessThanOrEqualTo(segmentCount * 400);
    }
    assertThat(stat(index, "segmentMemberReads")).as("member reads").isZero();
  }

  /**
   * The PQ search with an allow-list small next to the segments. Re-ranked it takes the pre-filter plan, which reads the segments'
   * members; on the PQ scores alone, with the PQ plan's own threshold set so low that it walks, the segments are still read member by
   * member rather than walked with the allow-list.
   */
  @Test
  void approximateSearchWithASelectiveAllowListReadsSegmentMembers() {
    segmented = 6_000;
    segmentSize = 2_000;
    type = "DocPq";
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY, 0.001f);
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName(type).withTotalBuckets(1).create().createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON " + type + " (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"quantization\": \"PRODUCT\", \"pqClusters\": 32, \"maxConnections\": 16, "
          + "\"beamWidth\": 100}");
    });
    final LSMVectorIndex index = loadIntoSegments();
    assertThat(index.isPQSearchAvailable()).as("the scenario needs a trained codebook").isTrue();
    final List<RID> written = new ArrayList<>(vectors.keySet());
    final Set<RID> allowed = new HashSet<>();
    final Random random = new Random(13);
    while (allowed.size() < 10)
      allowed.add(written.get(random.nextInt(BASE)));
    while (allowed.size() < 60)
      allowed.add(written.get(BASE + random.nextInt(segmented)));
    final Set<RID> inSegments = segmentRids(index);

    final long readsBefore = stat(index, "segmentMemberReads");
    final long preFilterBefore = stat(index, "preFilterSearches");
    int segmentRows = 0;
    for (int q = 0; q < 10; q++) {
      final float[] query = vector(15_000_000 + q);
      final List<RID> reranked = ridsOf(index.findNeighborsFromVectorApproximate(query, K, K, 4, allowed, WorkGuard.forCommandDeadline(null)));
      assertThat(reranked).as("query %d, re-ranked", q).containsExactlyInAnyOrderElementsOf(bruteForce(query, K, allowed));

      final List<RID> pqOnly = ridsOf(index.findNeighborsFromVectorApproximate(query, K, K, 0, allowed, WorkGuard.forCommandDeadline(null)));
      assertThat(pqOnly).as("query %d, PQ scores alone", q).hasSize(K).doesNotHaveDuplicates();
      assertThat(allowed).as("query %d, PQ scores alone, within the allow-list", q).containsAll(pqOnly);
      for (final RID rid : pqOnly)
        if (inSegments.contains(rid))
          segmentRows++;
    }
    assertThat(segmentRows).as("rows the PQ-scored answers took from segments").isGreaterThan(0);
    assertThat(stat(index, "preFilterSearches") - preFilterBefore).as("re-ranked searches on the pre-filter plan").isEqualTo(10L);
    assertThat(stat(index, "segmentMemberReads") - readsBefore).as("segment member reads, both plans").isEqualTo(20L);
  }

  /** The delta-scan budget that triggers a full rebuild is charged for the buffer's rows a search compares, never for the segments'. */
  @Test
  void segmentRowsAreNotChargedToTheDeltaScanBudget() {
    final LSMVectorIndex index = loadIntoSegments();
    final long buffered = index.getDeltaSizeForTest();
    for (int q = 0; q < 5; q++) {
      final long before = stat(index, "deltaScanWorkSinceRebuild");
      final List<Pair<RID, Float>> plain = index.findNeighborsFromVector(vector(13_000_000 + q), K, EF_SEARCH);
      assertThat(stat(index, "deltaScanWorkSinceRebuild") - before).as("work charged by plain query %d", q)
          .isLessThanOrEqualTo(buffered);
      assertThat(plain).hasSize(K);

      final long beforeGrouped = stat(index, "deltaScanWorkSinceRebuild");
      index.findNeighborsFromVectorGrouped(vector(13_000_000 + q), 5, 2, EF_SEARCH, null, groupOf::get);
      assertThat(stat(index, "deltaScanWorkSinceRebuild") - beforeGrouped).as("work charged by grouped query %d", q)
          .isLessThanOrEqualTo(buffered);
    }
  }

  /**
   * One RID held by a segment and by a buffer row (a full rebuild that leaves the id unreachable re-queues it while the segment stays):
   * the merge admits it once, so the distinct next-nearest row keeps its place. Exact and PQ-scored paths alike.
   */
  @Test
  void aRidInTheBufferAndInASegmentIsReturnedOnce() {
    final LSMVectorIndex index = loadIntoSegments();
    final RID rid = segmentRids(index).iterator().next();
    final float[] query = vectors.get(rid);
    assertThat(index.requeueSegmentVectorIntoDeltaBufferForTest(rid, query)).as("vector id requeued").isNotNegative();

    final List<Pair<RID, Float>> found = index.findNeighborsFromVector(query, 2, EF_SEARCH);
    assertThat(ridsOf(found)).as("k=2 by the vector of %s", rid).doesNotHaveDuplicates()
        .containsExactlyInAnyOrderElementsOf(bruteForce(query, 2, null));
  }

  /**
   * One vector id held by two segments: a rebuild that leaves it unreachable keeps its segment and re-queues it, and a later cut takes
   * the re-queued row into a second segment. Both segments offer it ahead of the next-nearest row, and the segments' best k are taken
   * per RID, so the duplicate does not push that row out of the k the merge is handed.
   */
  @Test
  void aRidHeldByTwoSegmentsTakesOneSlotOfTheSegmentHits() {
    final LSMVectorIndex index = loadIntoSegments();
    final Set<RID> inSegments = segmentRids(index);
    RID rid = null;
    for (final RID candidate : inSegments)
      if (inSegments.contains(bruteForce(vectors.get(candidate), 2, null).get(1))) {
        rid = candidate;
        break;
      }
    assertThat(rid).as("a segment row whose next-nearest row is a segment row too").isNotNull();
    final float[] query = vectors.get(rid);
    final int segmentsBefore = index.getSegmentCountForTest();
    final int vectorId = index.requeueSegmentVectorIntoDeltaBufferForTest(rid, query);
    assertThat(vectorId).as("vector id requeued").isNotNegative();

    // The re-queued row is cut with the rows written behind it
    insert(segmentSize - index.getDeltaSizeForTest());
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getSegmentCountForTest() == segmentsBefore + 1);
    int held = 0;
    for (final int id : index.segmentVectorIdsForTest())
      if (id == vectorId)
        held++;
    assertThat(held).as("segments holding vector id %d", vectorId).isEqualTo(2);

    final List<Pair<RID, Float>> found = index.findNeighborsFromVector(query, 2, EF_SEARCH);
    assertThat(ridsOf(found)).as("k=2 by the vector of %s", rid).doesNotHaveDuplicates()
        .containsExactlyInAnyOrderElementsOf(bruteForce(query, 2, null));
  }

  @Test
  void aRidInTheBufferAndInASegmentIsReturnedOnceByThePqSearch() {
    type = "DocPq";
    database.transaction(() -> {
      database.getSchema().buildDocumentType().withName(type).withTotalBuckets(1).create().createProperty("embedding", Type.ARRAY_OF_FLOATS);
      database.command("sql", "CREATE INDEX ON " + type + " (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"quantization\": \"PRODUCT\", \"pqClusters\": 32, \"maxConnections\": 16, "
          + "\"beamWidth\": 100}");
    });
    final LSMVectorIndex index = loadIntoSegments();
    assertThat(index.isPQSearchAvailable()).as("the scenario needs a trained codebook").isTrue();
    final RID rid = segmentRids(index).iterator().next();
    final float[] query = vectors.get(rid);
    assertThat(index.requeueSegmentVectorIntoDeltaBufferForTest(rid, query)).as("vector id requeued").isNotNegative();

    final List<RID> pqOnly = ridsOf(index.findNeighborsFromVectorApproximate(query, 2, EF_SEARCH, 0, null,
        WorkGuard.forCommandDeadline(null)));
    assertThat(pqOnly).as("k=2 by the vector of %s, PQ scores alone", rid).hasSize(2).doesNotHaveDuplicates().contains(rid);
  }

  /**
   * A grouped search that fails while it sets its segment walk up (a deadline met while it reads an allow-list's members, a walk that
   * cannot be opened) gives its main graph searcher back like a search that fails in the walk: none is left lent.
   */
  @Test
  void aGroupedSearchFailingInItsSegmentSetupLeaksNoSearcher() {
    final LSMVectorIndex index = loadIntoSegments();
    final GraphSearcherPool searchers = index.getSearcherPool();
    index.findNeighborsFromVectorGrouped(vector(22_000_000), 5, 2, EF_SEARCH, null, groupOf::get);
    assertThat(searchers.lentForTest()).as("searchers lent after a search that completed").isZero();

    final IllegalStateException injected = new IllegalStateException("segment setup failed");
    index.setBeforeGroupedSegmentSetupForTest(() -> {
      throw injected;
    });
    try {
      final Throwable thrown = catchThrowable(() -> index.findNeighborsFromVectorGrouped(vector(22_000_001), 5, 2, EF_SEARCH, null,
          groupOf::get));
      assertThat(thrown).as("the search").isNotNull();
      // The failure the setup hook raised, so the search did reach its segment setup with the searcher borrowed
      Throwable cause = thrown;
      while (cause != null && cause != injected)
        cause = cause.getCause();
      assertThat(cause).as("the setup failure in the chain of " + thrown).isSameAs(injected);
    } finally {
      index.setBeforeGroupedSegmentSetupForTest(null);
    }
    assertThat(searchers.lentForTest()).as("searchers lent after a search that failed in its segment setup").isZero();
  }

  /**
   * A grouped walk deepens the segments for every graph candidate the cap takes, except one whose vector cannot be read (its score says
   * nothing about where it lies). A real candidate that scores exactly 0, the floor of COSINE and DOT_PRODUCT (an antipodal vector), is
   * not that one: only the sentinel's own bits mark a node unreadable.
   */
  /**
   * The walk-level form of the sentinel's test: a main graph candidate that scores exactly 0 (the antipode of the query under COSINE),
   * of the one group asked for, whose rows otherwise all lie in the segments, past their first walks. Before the antipode takes a slot
   * the segments are deepened to its score, so their rows of the group, every one of them nearer, fill the cap first. Taken for an
   * unreadable node, the antipode was admitted before the segments were deepened, and stayed in the answer.
   */
  @Test
  void anAntipodalCandidateDeepensTheSegmentsBeforeItIsAdmitted() {
    segmented = 6_000;
    segmentSize = 2_000;
    final float[] query = new float[DIMENSIONS];
    query[0] = 1;
    final float[] antipode = new float[DIMENSIONS];
    antipode[0] = -1;
    groupFn = ordinal -> ordinal == 7 || (ordinal >= BASE && ordinal % 25 == 0) ? 2 : 0;
    vectorFn = ordinal -> {
      if (ordinal == 7)
        return antipode.clone();
      final float[] v = vector(ordinal);
      // The group's segment rows face away from the query (cosine about -0.6): past every first walk, nearer than the antipode
      if (ordinal >= BASE && ordinal % 25 == 0)
        v[0] = -3;
      return v;
    };
    final LSMVectorIndex index = loadIntoSegments();
    final RID antipodeRid = new ArrayList<>(vectors.keySet()).get(7);
    final int antipodeId = index.residentLocationsForTest().getVectorIdsForRid(antipodeRid)[0];
    assertThat(index.deltaVectorIdsForTest()).as("the antipode is a node of the main graph, not a buffer row").doesNotContain(antipodeId);
    assertThat(VectorSimilarityFunction.COSINE.compare(VTS.createFloatVector(query), VTS.createFloatVector(antipode)))
        .as("the antipode's score").isEqualTo(0.0f);

    final List<Pair<RID, Float>> inGroup = new ArrayList<>();
    for (final Map.Entry<RID, float[]> e : vectors.entrySet())
      if (groupOf.get(e.getKey()) == 2)
        inGroup.add(new Pair<>(e.getKey(), distance(query, e.getValue())));
    inGroup.sort(Comparator.comparing(Pair::getSecond));
    final List<RID> expected = ridsOf(inGroup.subList(0, 10));
    assertThat(expected).as("the brute force").doesNotContain(antipodeRid);

    final List<RID> found = ridsOf(index.findNeighborsFromVectorForGroups(query, Set.of(2), 10, 50, null, groupOf::get,
        Float.POSITIVE_INFINITY));
    assertThat(found).as("the answer").doesNotContain(antipodeRid).hasSize(10);
  }

  /**
   * A main graph node whose vector cannot be read, while its record and group key still resolve: it scores the floor, so every row of
   * the segments outranks it, as every buffer row does. With one slot to fill and the group's rows all past the segments' first walks,
   * the segments are offered whole before it is admitted, and their nearest row of the group takes the slot.
   */
  @Test
  void anUnreadableCandidateTakesNoSlotASegmentRowIsOwed() {
    segmented = 6_000;
    segmentSize = 2_000;
    final float[] query = new float[DIMENSIONS];
    query[0] = 1;
    groupFn = ordinal -> ordinal == 7 || (ordinal >= BASE && ordinal % 25 == 0) ? 2 : 0;
    vectorFn = ordinal -> {
      final float[] v = vector(ordinal);
      // The group's segment rows face away from the query: past every first walk
      if (ordinal >= BASE && ordinal % 25 == 0)
        v[0] = -3;
      return v;
    };
    final LSMVectorIndex index = loadIntoSegments();
    final RID unreadableRid = new ArrayList<>(vectors.keySet()).get(7);
    final int unreadableId = index.residentLocationsForTest().getVectorIdsForRid(unreadableRid)[0];
    assertThat(index.deltaVectorIdsForTest()).as("a node of the main graph, not a buffer row").doesNotContain(unreadableId);

    final List<Pair<RID, Float>> inGroup = new ArrayList<>();
    for (final Map.Entry<RID, float[]> e : vectors.entrySet())
      if (groupOf.get(e.getKey()) == 2 && !e.getKey().equals(unreadableRid))
        inGroup.add(new Pair<>(e.getKey(), distance(query, e.getValue())));
    inGroup.sort(Comparator.comparing(Pair::getSecond));
    assertThat(segmentRids(index)).as("the nearest row of the group lies in a segment").contains(inGroup.getFirst().getFirst());

    final int hitsBefore = index.forcedUnreadableHitsForTest();
    index.setForcedUnreadableVectorIdsForTest(new int[] { unreadableId });
    try {
      final List<RID> found = ridsOf(index.findNeighborsFromVectorForGroups(query, Set.of(2), 1, 50, null, groupOf::get,
          Float.POSITIVE_INFINITY));
      // The walk reached the forced node and took it for unreadable: the fallback this test is about ran
      assertThat(index.forcedUnreadableHitsForTest() - hitsBefore).as("candidates taken for unreadable").isPositive();
      assertThat(found).as("the answer").containsExactly(inGroup.getFirst().getFirst());
    } finally {
      index.setForcedUnreadableVectorIdsForTest(null);
    }
  }

  @Test
  void aRealScoreOfZeroIsNotTakenForAnUnreadableNode() {
    final float antipodal = VectorSimilarityFunction.COSINE.compare(VTS.createFloatVector(new float[] { 1, 0 }),
        VTS.createFloatVector(new float[] { -1, 0 }));
    assertThat(antipodal).as("the COSINE score of an antipodal vector").isEqualTo(0.0f);
    assertThat(LSMVectorIndex.isUnreadableNodeScore(antipodal)).as("an antipodal candidate is unreadable").isFalse();
  }

  /**
   * A group key that cannot be resolved when the walk asks whether a graph candidate would take a slot is the verdict for that
   * candidate: it is dropped as unresolved, not resolved a second time on admission, where it would be admitted without the segments
   * having been deepened to its distance first.
   */
  @Test
  void aGroupKeyThatFailsToResolveOnceIsNotResolvedAgainOnAdmission() {
    final LSMVectorIndex index = loadIntoSegments();
    final List<RID> written = new ArrayList<>(vectors.keySet());
    final RID failing = written.get(7);
    final AtomicInteger asked = new AtomicInteger();
    final Function<RID, Object> resolver = rid -> {
      if (rid.equals(failing) && asked.incrementAndGet() == 1)
        throw new IllegalStateException("record not readable right now");
      return groupOf.get(rid);
    };
    final List<RID> found = ridsOf(index.findNeighborsFromVectorGrouped(vectors.get(failing), 5, 2, EF_SEARCH, null, resolver));
    assertThat(asked.get()).as("times the failing record's group key was resolved").isEqualTo(1);
    assertThat(found).as("the answer").doesNotContain(failing);
  }

  @Test
  void noRowAppearsTwice() {
    final LSMVectorIndex index = loadIntoSegments();
    for (int q = 0; q < 50; q++) {
      final List<RID> found = ridsOf(index.findNeighborsFromVector(vector(7_000_000 + q), 50, EF_SEARCH));
      assertThat(found).as("query %d", q).hasSize(50).doesNotHaveDuplicates();
    }
  }

  /** Builds the main graph over BASE vectors, then writes the segmented ones with cuts on, and waits for the cuts to settle. */
  private LSMVectorIndex loadIntoSegments() {
    final LSMVectorIndex index = load();
    cut(index);
    return index;
  }

  /** Builds the main graph over BASE vectors, then writes the segmented ones with cuts off: they all stay in the buffer. */
  private LSMVectorIndex load() {
    insert(BASE);
    final LSMVectorIndex index = index();
    // The first search builds the main graph over what is written so far
    index.findNeighborsFromVector(vector(-1), 1);
    assertThat(index.getStats().get("graphNodeCount")).as("main graph").isEqualTo((long) BASE);
    insert(segmented);
    assertThat(index.getDeltaSizeForTest()).as("buffered").isEqualTo(segmented);
    return index;
  }

  /** Turns cuts on and drives them with one more write, then waits for the buffer to drain below the segment size. */
  private void cut(final LSMVectorIndex index) {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, segmentSize);
    insert(1);
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(50))
        .until(() -> !index.isSegmentCutInFlightForTest() && index.getDeltaSizeForTest() < segmentSize);
    assertThat(index.getSegmentCountForTest()).as("published segments").isGreaterThanOrEqualTo(segmented / segmentSize);
    assertThat(index.getStats().get("graphNodeCount")).as("main graph, not rebuilt").isEqualTo((long) BASE);
  }

  private Set<RID> segmentRids(final LSMVectorIndex index) {
    final Set<RID> rids = new HashSet<>();
    for (final int id : index.segmentVectorIdsForTest())
      if (id >= 0) {
        final RID rid = index.residentLocationsForTest().getRid(id);
        if (rid != null)
          rids.add(rid);
      }
    return rids;
  }

  private static long stat(final LSMVectorIndex index, final String name) {
    return ((Number) index.getStats().get(name)).longValue();
  }

  private static void assertOnceAtDistance(final List<Pair<RID, Float>> rows, final RID rid, final float expected) {
    int seen = 0;
    for (final Pair<RID, Float> row : rows)
      if (row.getFirst().equals(rid)) {
        seen++;
        assertThat(row.getSecond()).as("distance of %s", rid).isCloseTo(expected, offset(1e-4f));
      }
    assertThat(seen).as("times %s is returned", rid).isEqualTo(1);
  }

  private List<RID> bruteForce(final float[] query, final int k, final Set<RID> allowed) {
    final List<Pair<RID, Float>> all = new ArrayList<>();
    for (final Map.Entry<RID, float[]> e : vectors.entrySet())
      if (allowed == null || allowed.contains(e.getKey()))
        all.add(new Pair<>(e.getKey(), distance(query, e.getValue())));
    all.sort(Comparator.comparing(Pair::getSecond));
    return ridsOf(all.subList(0, Math.min(k, all.size())));
  }

  /** The nearest rows under a cap of {@code limit} groups of {@code groupSize} rows each, admitted in distance order. */
  private List<RID> bruteForceGrouped(final float[] query, final int limit, final int groupSize, final Set<RID> allowed) {
    final List<Pair<RID, Float>> all = new ArrayList<>();
    for (final Map.Entry<RID, float[]> e : vectors.entrySet())
      if (allowed == null || allowed.contains(e.getKey()))
        all.add(new Pair<>(e.getKey(), distance(query, e.getValue())));
    all.sort(Comparator.comparing(Pair::getSecond));
    final Map<Integer, Integer> taken = new HashMap<>();
    final List<RID> admitted = new ArrayList<>();
    for (final Pair<RID, Float> row : all) {
      final int group = groupOf.get(row.getFirst());
      final Integer count = taken.get(group);
      if (count == null) {
        if (taken.size() >= limit)
          continue;
        taken.put(group, 1);
        admitted.add(row.getFirst());
      } else if (count < groupSize) {
        taken.put(group, count + 1);
        admitted.add(row.getFirst());
      }
      if (admitted.size() == limit * groupSize)
        break;
    }
    return admitted;
  }

  private static float distance(final float[] a, final float[] b) {
    return LSMVectorIndex.scoreToDistance(VectorSimilarityFunction.COSINE,
        VectorSimilarityFunction.COSINE.compare(VTS.createFloatVector(a), VTS.createFloatVector(b)));
  }

  private static List<RID> ridsOf(final List<Pair<RID, Float>> rows) {
    final List<RID> rids = new ArrayList<>(rows.size());
    for (final Pair<RID, Float> row : rows)
      rids.add(row.getFirst());
    return rids;
  }

  private void insert(final int count) {
    for (int done = 0; done < count; done += BATCH) {
      final int n = Math.min(BATCH, count - done);
      database.transaction(() -> {
        for (int i = 0; i < n; i++) {
          final int ordinal = seed++;
          final float[] v = vectorFn.apply(ordinal);
          final boolean isAlpha = ordinal % 4 == 0;
          final RID rid = database.newDocument(type).set("embedding", v).set("grp", groupFn.applyAsInt(ordinal))
              .set("text", isAlpha ? "alpha" : "beta").save().getIdentity();
          vectors.put(rid, v);
          groupOf.put(rid, groupFn.applyAsInt(ordinal));
          alpha.put(rid, isAlpha);
        }
      });
    }
  }

  private LSMVectorIndex index() {
    final TypeIndex typeIndex = database.getSchema().getType(type).getPolymorphicIndexByProperties("embedding");
    return (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  private static float[] vector(final long seed) {
    final Random random = new Random(seed);
    final float[] vector = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      vector[i] = (float) random.nextGaussian();
    return vector;
  }
}
