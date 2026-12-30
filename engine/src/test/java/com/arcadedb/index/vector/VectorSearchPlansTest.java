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
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the searches of an {@link LSMVectorIndex} owe their caller on every plan that can answer it: the graph walk,
 * the scans that replace it, the pre-filter plan and the delta buffer (#15592).
 * <p>
 * The vectors lie on a line, so the distance of every row is known and the answer of a grouped search is compared with the group cap
 * applied to the sorted rows. A search that sets {@code efSearch} walks the graph; at the default beam a graph this small is scanned
 * instead (#15423), so a test of the walk has to set it.
 */
class VectorSearchPlansTest {
  // At or above LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE: a search does not rebuild the graph, so new rows stay in the delta buffer.
  // More than two intervals of WorkGuard.checkPeriodically, so a scan that never checks is told from one that does
  private static final int   ROWS       = 3_000;
  private static final int   BEAM       = 100;
  private static final float QUERY_AT   = 1_000.1f;
  /** The iterations between two checks of {@link WorkGuard#checkPeriodically}. */
  private static final int   CHECKED_EVERY = 1_024;
  private static final int   TERMINATED_AT = 500;

  private static final GlobalConfiguration[] SETTINGS = { GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD,
      GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO, GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS,
      GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
      GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY };

  private final RunningQueryRegistry registry = new RunningQueryRegistry();
  private final Map<RID, Float>      at       = new HashMap<>();
  private final List<RID>            rids     = new ArrayList<>();

  @TempDir
  Path tempDir;

  private DatabaseFactory factory;
  private Database        db;
  // Rows on a line share their quantized codes, and a build leaves most nodes of such a graph unreachable: a quantized index gets rows
  // scattered in space instead, with enough dimensions for nearly every row to have a code of its own, and its tests do not ask for the
  // distance of a row
  private boolean         scattered;
  private int             dimensions;
  private int             scatteredDimensions = 32;

  @BeforeEach
  void freezeTheGraph() {
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.setValue(1_000_000);
    GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO.setValue(0f);
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
    GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO.setValue(0f);
    factory = new DatabaseFactory(tempDir.resolve("db").toString());
  }

  @AfterEach
  void close() {
    if (db != null && db.isOpen())
      db.close();
    factory.close();
    for (final GlobalConfiguration setting : SETTINGS)
      setting.reset();
  }

  // ------------------------------------------------------------------------------------------------- the grouped search

  @Test
  void aGroupedWalkRanksDeltaAndGraphRowsTogether() {
    create("NONE", "", ROWS);
    insert(200, i -> 990.33f + i / 10f);

    for (final int efSearch : new int[] { BEAM, -1 })
      assertThat(positions(index().findNeighborsFromVectorGrouped(query(), 6, 3, efSearch, null, this::group))).as("efSearch " + efSearch)
          .isEqualTo(expected(6, 3, null, Float.POSITIVE_INFINITY, rid -> true));
  }

  @Test
  void aGroupedWalkOfGivenGroupsStopsAtTheDistanceBound() {
    create("NONE", "", ROWS);
    insert(200, i -> 990.33f + i / 10f);
    final Set<Object> groups = Set.of(3, 7, 11);

    final float bound = distance(1_050f);
    final List<Float> expected = expected(3, 40, groups, bound, rid -> true);
    assertThat(expected).as("the bound ends the answer, not the cap").hasSizeBetween(10, 100);
    for (final int efSearch : new int[] { BEAM, -1 })
      assertThat(positions(index().findNeighborsFromVectorForGroups(query(), groups, 40, efSearch, null, this::group, bound))).as(
          "efSearch " + efSearch).isEqualTo(expected);
    // The first walk of this index: its cost is the average
    assertThat(stat("graphWalkVisitedAvg")).as("the walk ends past the bound, not with its budget of 16 beams").isBetween(1L, 10L * BEAM);
  }

  @Test
  void aBinarySearchOfGivenGroupsBoundsTheExactDistanceNotTheOneOfTheCodes() {
    create("BINARY", "", ROWS);

    // The code of a vector says which components are above its median. The query is a stored vector with two components swapped, one from
    // each side of the median and nearly equal: next to the row, and another code. Compared with the distance of the codes, the bound
    // would leave the row out
    int row = 0;
    float gap = Float.MAX_VALUE;
    for (int i = 0; i < ROWS; i++) {
      final float[] sorted = vector(i);
      Arrays.sort(sorted);
      if (sorted[dimensions / 2 + 1] - sorted[dimensions / 2 - 1] < gap) {
        gap = sorted[dimensions / 2 + 1] - sorted[dimensions / 2 - 1];
        row = i;
      }
    }
    final float[] query = vector(row);
    final float[] sorted = query.clone();
    Arrays.sort(sorted);
    for (int c = 0; c < dimensions; c++)
      if (query[c] == sorted[dimensions / 2 - 1])
        query[c] = sorted[dimensions / 2 + 1];
      else if (query[c] == sorted[dimensions / 2 + 1])
        query[c] = sorted[dimensions / 2 - 1];

    // The search is asked for all the rows: what leaves one out is the bound, never the beam or the cap
    assertThat(index().findNeighborsFromVectorForGroups(query, Set.of("all"), ROWS, ROWS, null, rid -> "all", 0.01f)).extracting(
        Pair::getFirst).containsExactly(rids.get(row));
  }

  @Test
  void aBinarySearchReranksAsManyRowsPerNeighbourAsTheIndexAsksFor() {
    create("BINARY", ", \"rerankOversample\": 200", ROWS);
    final int[] offered = new int[1];

    index().findNeighborsFromVectorGrouped(query(), 5, 1, 10, null, rid -> ++offered[0]);
    // The rows of the delta buffer are offered on top of the ones the walk was asked for
    assertThat(offered[0] - stat("deltaVectorsCount")).isGreaterThanOrEqualTo(5 * 200);
  }

  @Test
  void aCandidateWhoseGroupCannotBeResolvedIsSkipped() {
    create("NONE", "", ROWS);
    insert(50, i -> 995.33f + i / 10f);

    final Predicate<RID> fails = rid -> rid.getPosition() % 3 == 0;
    final Function<RID, Object> resolver = rid -> {
      if (fails.test(rid))
        throw new IllegalStateException("unreadable");
      return group(rid);
    };
    for (final int efSearch : new int[] { BEAM, -1 })
      assertThat(positions(index().findNeighborsFromVectorGrouped(query(), 5, 2, efSearch, null, resolver))).as("efSearch " + efSearch)
          .isEqualTo(expected(5, 2, null, Float.POSITIVE_INFINITY, fails.negate()));
  }

  @Test
  void theDeltaRowsFartherThanTheWalkFillTheGroupsItLeftOpen() {
    create("NONE", "", 1_200);
    final List<RID> far = insert(3, i -> 90_000f + i);

    final Function<RID, Object> resolver = rid -> far.contains(rid) ? rid : "graph";
    final List<Pair<RID, Float>> answer = index().findNeighborsFromVectorGrouped(query(), 4, 1, BEAM, null, resolver);
    assertThat(answer).extracting(Pair::getFirst).hasSize(4).endsWith(far.toArray(RID[]::new));
  }

  @Test
  void aShortGroupedAnswerNamesTheReasonAndTheWalkIsChargedWhole() {
    create("NONE", "", ROWS);
    final Function<RID, Object> oneGroup = rid -> "all";

    final long walked = stat("graphWalkVisitedAvg");
    final long searches = stat("searchOperations");
    assertThat(index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, null, oneGroup)).hasSize(1);
    assertThat(stat("groupedSearchesShortOfLimit")).as("the budget of 16 beams ended the walk before the graph did").isEqualTo(1L);
    assertThat(stat("groupedSearchesGroupsUnavailable")).isZero();
    assertThat(stat("searchOperations")).isEqualTo(searches + 1);
    // A moving average that takes a quarter of each sample: the sample is every pass of the walk, not the last one
    assertThat(stat("graphWalkVisitedAvg")).isGreaterThanOrEqualTo(walked + (16 * BEAM - walked) / 4);
  }

  @Test
  void aGraphOfWholeBeamsWalkedToItsEndIsNotShortOfItsBudget() {
    create("NONE", "", 12 * BEAM);

    assertThat(index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, null, rid -> "all")).hasSize(1);
    assertThat(stat("groupedSearchesGroupsUnavailable")).isEqualTo(1L);
    assertThat(stat("groupedSearchesShortOfLimit")).isZero();
    assertThat(stat("bruteForceScans")).as("the walk met every row, so none is left to score").isZero();
  }

  @Test
  void aWalkThatMetEveryAllowedRowIsNotShortOfItsBudget() {
    create("NONE", "", ROWS);
    // Too many for the pre-filter plan, fewer than the budget of the walk and no multiple of the beam
    final Set<RID> allowed = new HashSet<>(rids.subList(500, 1_350));

    assertThat(index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, allowed, rid -> "all")).hasSize(1);
    assertThat(stat("preFilterSearches")).isZero();
    assertThat(stat("groupedSearchesGroupsUnavailable")).isEqualTo(1L);
    assertThat(stat("groupedSearchesShortOfLimit")).isZero();
    assertThat(stat("bruteForceScans")).as("the walk met every row, so none is left to score").isZero();
  }

  @Test
  void aBinarySearchIsMeasuredAgainstTheGroupsAskedFor() {
    create("BINARY", "", ROWS);

    // Three groups are more than the two asked for, and fewer than the widened cap the walk of a BINARY index runs with
    for (final int efSearch : new int[] { BEAM, -1 })
      assertThat(index().findNeighborsFromVectorGrouped(query(), 2, 1, efSearch, null, rid -> rid.getPosition() % 3)).hasSize(2);
    assertThat(stat("groupedSearchesGroupsUnavailable") + stat("groupedSearchesShortOfLimit")).isZero();
  }

  // Regression: #15910
  /**
   * With 8 dimensions the 3,000 rows share about 70 one-bit codes: the walk leaves hundreds of them out, whatever its beam, and a
   * grouped search that asks for every row was answered without them. With 32 it leaves out a few.
   */
  @ParameterizedTest
  @ValueSource(ints = { 8, 32 })
  void aGroupedSearchOfEveryRowAnswersTheRowsTheWalkDidNotReach(final int dims) {
    scatteredDimensions = dims;
    create("BINARY", "", ROWS);
    final Set<Object> all = Set.of("all");

    for (final int row : new int[] { 7, 1_234, 2_900 }) {
      final float[] query = vector(row);
      query[0] += 0.0002f;
      final List<Pair<RID, Float>> answer = index().findNeighborsFromVectorForGroups(query, all, ROWS, ROWS, null, rid -> "all",
          Float.POSITIVE_INFINITY);
      assertThat(answer).extracting(Pair::getFirst).containsExactlyInAnyOrderElementsOf(rids);
      assertThat(answer.getFirst().getFirst()).as("the nearest row comes first").isEqualTo(rids.get(row));
      assertThat(index().findNeighborsFromVectorGrouped(query, 1, ROWS, ROWS, null, rid -> "all")).hasSize(ROWS);
    }

    // Too many for the pre-filter plan, listed and as a predicate
    final Set<RID> allowed = new HashSet<>(rids.subList(0, ROWS / 2));
    for (final Set<RID> members : List.of(allowed, new Predicated(allowed)))
      assertThat(index().findNeighborsFromVectorForGroups(query(), all, ROWS, ROWS, members, rid -> "all",
          Float.POSITIVE_INFINITY)).extracting(Pair::getFirst).containsExactlyInAnyOrderElementsOf(allowed);
    assertThat(stat("preFilterSearches")).isZero();

    // The rows the transaction removed stay out, the one it added is in
    db.begin();
    try {
      rids.subList(0, 100).forEach(rid -> db.deleteRecord(db.lookupByRID(rid, true)));
      final Set<RID> expected = new HashSet<>(rids.subList(100, ROWS));
      expected.add(db.newDocument("Doc").set("vector", vector(ROWS)).save().getIdentity());
      assertThat(index().findNeighborsFromVectorForGroups(query(), all, 2 * ROWS, ROWS, null, rid -> "all",
          Float.POSITIVE_INFINITY)).extracting(Pair::getFirst).containsExactlyInAnyOrderElementsOf(expected);
    } finally {
      db.rollback();
    }
  }

  // Regression: #15910
  @Test
  void theRowsAGroupedWalkDidNotReachTakeTheSlotsTheirDistanceEarns() {
    // Many copies of a few rows: the walk does not reach every node, whatever its beam
    create("NONE", "", 0, "EUCLIDEAN", false);
    final int copies = 200;
    insert(3 * copies, i -> (float) (i % 3));
    index().buildVectorGraphNow();
    final int[] unreachable = index().graphUnreachableOrdinalsForTest();
    assertThat(unreachable).isNotEmpty();
    for (final int ordinal : unreachable)
      index().takeDeltaEntryForTest(index().getOrdinalToVectorIdForTest()[ordinal]);

    // The second group does not exist, so the caps never fill and the walk runs dry with the first group already full of what it met
    final Set<Object> groups = Set.of("all", "none");
    final long scans = stat("bruteForceScans");
    for (int position = 0; position < 3; position++) {
      final float at = position;
      final float[] query = vector(at);
      assertThat(positions(index().findNeighborsFromVectorForGroups(query, groups, copies, 3 * copies, null, rid -> "all",
          Float.POSITIVE_INFINITY))).as("position " + position).hasSize(copies).containsOnly(at);
      assertThat(positions(index().findNeighborsFromVectorForGroups(query, groups, 3 * copies, 3 * copies, null, rid -> "all",
          0.5f))).as("bounded, position " + position).hasSize(copies).containsOnly(at);
    }
    assertThat(stat("bruteForceScans")).as("the walk came up short").isGreaterThan(scans);
  }

  // Regression: #15910
  @Test
  void aGroupedWalkKeepsTheRowsOnTheFarSideOfTheQuery() {
    create("INT8", "", 300, "DOT_PRODUCT");

    // Many rows score below zero, where a floor of zero would leave them to the scan that completes a short answer
    assertThat(index().findNeighborsFromVectorGrouped(query(), 1, 300, 300, null, rid -> "all")).hasSize(300);
    assertThat(stat("bruteForceScans")).isZero();
  }

  @Test
  void aGroupedSearchRefusesAQueryTheSimilarityCannotScore() {
    create("NONE", "", 10, "COSINE");

    assertThatThrownBy(() -> index().findNeighborsFromVectorGrouped(new float[dimensions], 2, 1, BEAM, null, rid -> "all")).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("zero vector");
  }

  // ------------------------------------------------------------------------------------------------- the scans

  @Test
  void theDeltaScanIsChargedForTheRowsItCompared() {
    create("NONE", "", ROWS);
    final long requeued = stat("deltaVectorsCount");
    final List<RID> delta = insert(200, i -> 990.33f + i / 10f);
    final Set<RID> allowed = new HashSet<>(rids);
    delta.subList(0, 150).forEach(allowed::remove);

    final long before = index().rebuildPolicy().deltaScanWorkForTest();
    index().findNeighborsFromVector(query(), 5, BEAM, allowed);
    assertThat(index().rebuildPolicy().deltaScanWorkForTest()).as("plain").isEqualTo(before + 50 + requeued);
    index().findNeighborsFromVectorGrouped(query(), 5, 1, BEAM, allowed, this::group);
    assertThat(index().rebuildPolicy().deltaScanWorkForTest()).as("grouped").isEqualTo(before + 2 * (50 + requeued));
  }

  @Test
  void theSelectivityOfAnAllowListIsMeasuredAgainstTheLiveVectors() {
    create("NONE", "", ROWS);
    // A fifth of the ordinals and more than a fifth of the live vectors
    final Set<RID> allowed = new HashSet<>(rids.subList(ROWS - 450, ROWS));
    index().findNeighborsFromVector(query(), 5, BEAM, allowed);
    assertThat(stat("preFilterSearches")).isEqualTo(1L);

    db.transaction(() -> rids.subList(0, ROWS / 2).forEach(rid -> db.deleteRecord(db.lookupByRID(rid, true))));
    index().findNeighborsFromVector(query(), 5, BEAM, allowed);
    assertThat(stat("preFilterSearches")).isEqualTo(1L);
  }

  @Test
  void aProductPreFilterPlanLeavesOutTheRowsTheTransactionRemoved() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);
    final Set<RID> allowed = new HashSet<>(rids.subList(1_000, 1_005));

    db.transaction(() -> {
      db.deleteRecord(db.lookupByRID(rids.get(1_002), true));
      assertThat(index().findNeighborsFromVectorApproximate(query(), 5, allowed)).extracting(Pair::getFirst)
          .containsExactlyInAnyOrder(rids.get(1_000), rids.get(1_001), rids.get(1_003), rids.get(1_004));
    });
    assertThat(stat("preFilterSearches")).isEqualTo(1L);
  }

  @Test
  void aProductSearchSortsTheDeltaRowsItScoredAgain() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);
    insert(300, i -> 1_000f + i * 2.5f);

    final List<Pair<RID, Float>> answer = index().findNeighborsFromVectorApproximate(query(), 400, null);
    assertThat(answer).hasSize(400).extracting(Pair::getSecond).isSorted();
  }

  @Test
  void anIndexThatSetsItsBeamIsWalkedAtThatBeam() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64, \"efSearch\": 64", ROWS);

    assertThat(stat("graphWalkVisitedAvg")).isZero();
    index().findNeighborsFromVectorApproximate(query(), 5, null);
    assertThat(stat("graphWalkVisitedAvg")).as("a walk is charged, a scan is not").isPositive();
  }

  // ------------------------------------------------------------------------------------------------- the plain and the PQ search

  @Test
  void everySearchRefusesTheSameArguments() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);
    final long searches = stat("searchOperations");

    for (final int rerankOversample : new int[] { -1, 0, 4 }) {
      final BiFunction<float[], Integer, List<Pair<RID, Float>>> search = (query, k) -> rerankOversample < 0 ?
          index().findNeighborsFromVector(query, k, BEAM) :
          index().findNeighborsFromVectorApproximate(query, k, BEAM, rerankOversample);
      assertThatThrownBy(() -> search.apply(new float[dimensions - 1], 5)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("does not match index dimension");
      assertThatThrownBy(() -> search.apply(query(), -1)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("k must be >= 0");
      assertThatThrownBy(() -> search.apply(null, 5)).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot be null");
      assertThat(search.apply(query(), 0)).isEmpty();
    }
    assertThatThrownBy(() -> index().findNeighborsFromVectorApproximate(query(), 5, BEAM, -1)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("rerankOversample");
    assertThat(stat("searchOperations")).as("a refused search is counted too, once it knows its path").isEqualTo(searches + 12);
  }

  @Test
  void everySearchIsCountedOnce() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);

    final long searches = stat("searchOperations");
    index().findNeighborsFromVector(query(), 5, BEAM);
    assertThat(stat("searchOperations")).isEqualTo(searches + 1);
    index().findNeighborsFromVectorApproximate(query(), 5, null);
    assertThat(stat("searchOperations")).isEqualTo(searches + 2);

    // The codes belong to no graph any more: the PQ search hands over to the exact one, and the two are one search
    final VectorProductQuantization.PQCodes codes = index().pqCodesForTest();
    index().setPqCodesForTest(codes.boundTo(codes.ordinalMap().clone()));
    final List<Pair<RID, Float>> exact = index().findNeighborsFromVectorApproximate(query(), 5, BEAM, 0);
    assertThat(stat("searchOperations")).isEqualTo(searches + 3);
    assertThat(exact).extracting(Pair::getSecond).isEqualTo(
        index().findNeighborsFromVector(query(), 5, BEAM).stream().map(Pair::getSecond).toList());
  }

  @Test
  void anExactSearchWalksAtTheBeamOfTheIndex() {
    create("NONE", ", \"efSearch\": 2500", ROWS);

    index().findNeighborsFromVector(query(), 5);
    // The first walk of an index is its whole average, and a walk visits its whole beam
    assertThat(stat("graphWalkVisitedAvg")).isGreaterThanOrEqualTo(2_500);
  }

  @Test
  void aBinarySearchReranksTheWholeBeamOfTheIndex() {
    create("BINARY", ", \"rerankOversample\": 1, \"efSearch\": " + ROWS, ROWS);
    final float[] query = query();

    // Every row is a candidate, so the stored vectors alone say which are nearest, not the codes
    final List<RID> nearest = rids.stream().sorted(Comparator.comparingDouble(rid -> squared(query, vector(at.get(rid))))).limit(5).toList();
    assertThat(index().findNeighborsFromVector(query, 5)).extracting(Pair::getFirst).isEqualTo(nearest);
  }

  @Test
  void aReRankedRowRemembersTheVectorItWasRankedBy() {
    create("BINARY", "", ROWS);
    final Pair<RID, Float> neighbor = index().findNeighborsFromVector(vector(7), 1).getFirst();
    assertThat(neighbor.getFirst()).isEqualTo(rids.get(7));
    assertThat(LSMVectorIndex.isStillRanked(neighbor)).isTrue();

    db.transaction(() -> db.lookupByRID(neighbor.getFirst(), true).asDocument().modify().set("vector", vector(9_999)).save());
    assertThat(LSMVectorIndex.isStillRanked(neighbor)).isFalse();
  }

  @Test
  void aProductWalkKeepsTheRowsOnTheFarSideOfTheQuery() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", 300, "DOT_PRODUCT");

    // A third of the rows score below zero, where a floor of zero would leave them to the scan that completes a short answer
    assertThat(index().findNeighborsFromVectorApproximate(query(), 200, 300, 0)).hasSize(200);
    assertThat(index().findNeighborsFromVectorApproximate(query(), 200, 300, 1)).hasSize(200);
    assertThat(stat("bruteForceScans")).isZero();
  }

  @Test
  void aShortProductWalkIsCompletedOnItsOwnScale() {
    // Many copies of a few rows: the walk does not reach every node, whatever its beam
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 2", 0, "EUCLIDEAN", false);
    insert(600, i -> (float) (i % 3));
    index().buildVectorGraphNow();
    final int[] unreachable = index().graphUnreachableOrdinalsForTest();
    assertThat(unreachable).isNotEmpty();
    for (final int ordinal : unreachable)
      index().takeDeltaEntryForTest(index().getOrdinalToVectorIdForTest()[ordinal]);

    for (final int rerankOversample : new int[] { 0, 1 }) {
      final long scans = stat("bruteForceScans");
      final List<Pair<RID, Float>> answer = index().findNeighborsFromVectorApproximate(query(), 600, 600, rerankOversample);
      assertThat(answer).extracting(Pair::getFirst).containsExactlyInAnyOrderElementsOf(rids);
      final Map<Float, Set<Float>> distances = new HashMap<>();
      for (final Pair<RID, Float> row : answer)
        distances.computeIfAbsent(at.get(row.getFirst()), position -> new HashSet<>()).add(row.getSecond());
      assertThat(distances.values()).as("one distance for each vector").hasSize(3).allSatisfy(each -> assertThat(each).hasSize(1));
      assertThat(stat("bruteForceScans")).as("the walk came up short").isEqualTo(scans + 1);
    }
  }

  @Test
  void aProductWalkRemembersTheVectorItRankedARowBy() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);
    final Pair<RID, Float> neighbor = index().findNeighborsFromVectorApproximate(vector(7), 1, BEAM, 0).getFirst();
    assertThat(LSMVectorIndex.isStillRanked(neighbor)).isTrue();

    db.transaction(() -> db.lookupByRID(neighbor.getFirst(), true).asDocument().modify().set("vector", vector(9_999)).save());
    assertThat(LSMVectorIndex.isStillRanked(neighbor)).isFalse();
  }

  @Test
  void aProductSearchRefusesAQueryTheSimilarityCannotScore() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", 300, "COSINE");

    assertThat(index().isPQSearchAvailable()).as("the PQ search itself refuses it").isTrue();
    assertThatThrownBy(() -> index().findNeighborsFromVectorApproximate(new float[dimensions], 5, null)).isInstanceOf(
        IllegalArgumentException.class).hasMessageContaining("zero vector");
  }

  @Test
  void anAllowListOfAnotherBucketIsAnsweredByNoRow() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", 300);
    final Set<RID> elsewhere = Set.of(db.newRID(rids.getFirst().getBucketId() + 1, 0));

    assertThat(index().findNeighborsFromVector(query(), 5, BEAM, elsewhere)).isEmpty();
    assertThat(index().findNeighborsFromVectorApproximate(query(), 5, elsewhere)).isEmpty();
  }

  @Test
  void aTransactionFindsItsOwnRowsInAnEmptyIndex() {
    create("NONE", "", 0);

    db.transaction(() -> {
      insert(3, i -> 1_000f + i);
      assertThat(positions(index().findNeighborsFromVector(query(), 5, BEAM))).containsExactly(1_000f, 1_001f, 1_002f);
      assertThat(positions(index().findNeighborsFromVectorApproximate(query(), 5, null))).containsExactly(1_000f, 1_001f, 1_002f);
    });
  }

  // Regression: #16286
  /**
   * A filtered walk that ends with its beam not full met every row the graph leads it to. The rows it met fill {@code k}, so the answer
   * looks complete, and it was returned without the nearest match when no walk reaches it.
   */
  @ParameterizedTest
  @ValueSource(strings = { "NONE", "PRODUCT" })
  void aFullAnswerOfAWalkThatRanDryHoldsTheNearestRowItDidNotReach(final String quantization) {
    final Set<Integer> unreachable = createRowsNoWalkReaches(quantization);

    final Set<Float> tested = new HashSet<>();
    for (final int ordinal : unreachable) {
      final RID missed = ridOf(ordinal);
      final float position = at.get(missed);
      if (!tested.add(position))
        continue;
      // The nearest match is the one no walk reaches; twenty others, all farther, are within reach
      final Set<RID> matching = new HashSet<>(Set.of(missed));
      for (int i = 0; i < rids.size() && matching.size() <= 20; i++)
        if (!unreachable.contains(i) && at.get(ridOf(i)) != position)
          matching.add(ridOf(i));
      final Set<RID> predicate = new Predicated(matching);
      final float[] query = vector(position);

      for (final int efSearch : new int[] { -1, 300 }) {
        assertNearest(missed, index().findNeighborsFromVector(query, 3, efSearch, predicate));
        // Re-ranked by a PRODUCT index; the exact search of an index without the codes
        assertNearest(missed, index().findNeighborsFromVectorApproximate(query, 3, efSearch, 10, predicate,
            WorkGuard.forCommandDeadline(null)));
        assertThat(index().findNeighborsFromVectorGrouped(query, 1, 1, efSearch, predicate, rid -> "all")).as("one group, filled")
            .extracting(Pair::getFirst).containsExactly(missed);
      }
    }
    assertThat(tested).isNotEmpty();
  }

  // Regression: #16286
  @Test
  void aBeamWiderThanTheGraphAnswersTheNearestRowsWhateverTheFilter() {
    createRowsNoWalkReaches("NONE");
    GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.setValue(0f);
    final int copies = rids.size() / 3;

    for (final Set<RID> allowed : Arrays.asList(null, new HashSet<>(rids.subList(0, rids.size() - 1))))
      for (int position = 0; position < 3; position++) {
        final float each = position;
        final int expected = (int) (allowed == null ? rids : allowed).stream().filter(rid -> at.get(rid) == each).count();
        assertThat(positions(index().findNeighborsFromVector(vector(each), expected, 2 * rids.size(), allowed))).as("position " + position)
            .hasSize(expected).containsOnly(each);
        assertThat(expected).isGreaterThanOrEqualTo(copies - 1);
      }
  }

  /** The completion is for a walk that ran dry: one whose beam was filled tests no record past the ones it met. */
  @Test
  void aWalkThatFilledItsBeamIsNotCompleted() {
    create("NONE", "", ROWS);
    final int[] tested = new int[1];
    final Set<RID> even = new Predicated(new HashSet<>(rids.stream().filter(rid -> rid.getPosition() % 2 == 0).toList())) {
      @Override
      public boolean contains(final Object rid) {
        ++tested[0];
        return super.contains(rid);
      }
    };

    assertThat(index().findNeighborsFromVector(query(), 5, BEAM, even)).hasSize(5);
    assertThat(tested[0]).as("a beam of %d at a selectivity of one half", BEAM).isLessThan(ROWS / 3);
  }

  /** Many copies of three rows, with the nodes no layer of the graph leads to taken out of the delta buffer: their ordinals. */
  private Set<Integer> createRowsNoWalkReaches(final String quantization) {
    create(quantization, quantization.equals("NONE") ? "" : ", \"pqSubspaces\": 4, \"pqClusters\": 2", 0, "EUCLIDEAN", false);
    insert(600, i -> (float) (i % 3));
    index().buildVectorGraphNow();
    final Set<Integer> unreachable = new HashSet<>();
    for (final int ordinal : index().graphUnreachableOrdinalsForTest()) {
      index().takeDeltaEntryForTest(index().getOrdinalToVectorIdForTest()[ordinal]);
      unreachable.add(ordinal);
    }
    assertThat(unreachable).isNotEmpty();
    return unreachable;
  }

  private RID ridOf(final int ordinal) {
    return index().vectorIndex().getRid(index().getOrdinalToVectorIdForTest()[ordinal]);
  }

  private static void assertNearest(final RID nearest, final List<Pair<RID, Float>> answer) {
    assertThat(answer).hasSize(3);
    assertThat(answer.getFirst().getFirst()).isEqualTo(nearest);
  }

  // ------------------------------------------------------------------------------------------------- a terminated statement

  @Test
  void aTerminatedStatementStopsEveryScan() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);
    GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.setValue(1f);
    GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY.setValue(1f);
    final List<RID> allButOne = rids.subList(1, ROWS);
    assertThat(stat("deltaVectorsCount")).as("the statement ends in the scan under test, not in the one of the delta buffer")
        .isLessThan(TERMINATED_AT);

    assertStops("the pre-filter plan", allButOne, rid -> true,
        (allowed, guard) -> index().findNeighborsFromVector(query(), 5, BEAM, allowed, guard));
    assertStops("the scan of every ordinal", rids, rid -> true,
        (allowed, guard) -> index().findNeighborsFromVector(query(), 5, BEAM, allowed, guard));
    assertStops("the grouped pre-filter plan", allButOne, rid -> true,
        (allowed, guard) -> index().findNeighborsFromVectorGrouped(query(), 5, 1, BEAM, allowed, this::group, guard));
    assertStops("the PQ pre-filter plan", allButOne, rid -> true,
        (allowed, guard) -> index().findNeighborsFromVectorApproximate(query(), 5, BEAM, 0, allowed, guard));
    GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY.setValue(0f);
    assertStops("the PQ scan", allButOne, rid -> true,
        (allowed, guard) -> index().findNeighborsFromVectorApproximate(query(), 5, -1, 0, allowed, guard));
  }

  @Test
  void aTerminatedStatementStopsTheScanOfTheDeltaBuffer() {
    create("NONE", "", 1_200);
    final Set<RID> delta = new HashSet<>(insert(2_500, i -> 5_000f + i));

    assertStops("the delta scan", rids, delta::contains,
        (allowed, guard) -> index().findNeighborsFromVector(query(), 5, BEAM, allowed, guard));
    assertStops("the grouped delta scan", rids, delta::contains,
        (allowed, guard) -> index().findNeighborsFromVectorGrouped(query(), 5, 1, BEAM, allowed, this::group, guard));
  }

  @Test
  void aReadOnlyDatabaseWithoutAGraphCountsAndStopsItsScans() {
    create("NONE", "", ROWS, "EUCLIDEAN", false);
    db.close();
    db = factory.open(ComponentFile.MODE.READ_ONLY);

    index().findNeighborsFromVector(query(), 5, BEAM);
    index().findNeighborsFromVectorGrouped(query(), 5, 1, BEAM, null, this::group);
    assertThat(stat("bruteForceScans")).isEqualTo(2L);
    assertStops("the scan without a graph", rids, rid -> true,
        (allowed, guard) -> index().findNeighborsFromVector(query(), 5, BEAM, allowed, guard));
  }

  @Test
  void aTerminatedStatementStopsAGroupedWalkBetweenItsPasses() {
    create("NONE", "", ROWS);
    final int[] calls = new int[1];
    assertThatThrownBy(() -> terminating((guard, terminate) -> index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, null, rid -> {
      if (++calls[0] == 10)
        terminate.run();
      return "all";
    }, guard))).isInstanceOf(QueryTerminatedException.class);
    assertThat(calls[0]).isLessThanOrEqualTo(BEAM + (int) stat("deltaVectorsCount"));
    assertThat(index().searchCaches().getSearcherPool().size()).as("a searcher stopped halfway is not handed to the next search").isZero();

    index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, null, this::group);
    assertThat(index().searchCaches().getSearcherPool().size()).as("one that ended its walk is").isEqualTo(1);
  }

  @Test
  void aTerminatedStatementStopsBeforeTheGroupedRerankReadsTheVectors() {
    create("BINARY", "", ROWS);
    final int[] calls = new int[1];
    index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, null, rid -> ++calls[0]);
    final int last = calls[0];
    calls[0] = 0;
    assertThatThrownBy(() -> terminating((guard, terminate) -> index().findNeighborsFromVectorGrouped(query(), 2, 1, BEAM, null, rid -> {
      if (++calls[0] == last)
        terminate.run();
      return calls[0];
    }, guard))).isInstanceOf(QueryTerminatedException.class);
  }

  // Regression: #15910
  @Test
  void aTerminatedStatementStopsTheRowsOfAScanFromBeingGrouped() {
    create("NONE", "", ROWS);
    final int[] calls = new int[1];
    // At the default beam every row is scored first, then offered to the caps, which one group leaves open to the last row
    assertThatThrownBy(() -> terminating((guard, terminate) -> index().findNeighborsFromVectorGrouped(query(), 2, 1, -1, null, rid -> {
      if (++calls[0] == TERMINATED_AT)
        terminate.run();
      return "all";
    }, guard))).isInstanceOf(QueryTerminatedException.class);
    assertThat(calls[0]).isBetween(TERMINATED_AT, TERMINATED_AT + CHECKED_EVERY);
  }

  @Test
  void aTerminatedStatementGetsNoSearchAtAll() {
    // Too few rows for any loop of the search to ask the guard
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", 300);

    for (final int rerankOversample : new int[] { -1, 0, 4 })
      assertThatThrownBy(() -> terminating((guard, terminate) -> {
        terminate.run();
        return rerankOversample < 0 ?
            index().findNeighborsFromVector(query(), 5, -1, null, guard) :
            index().findNeighborsFromVectorApproximate(query(), 5, -1, rerankOversample, null, guard);
      })).isInstanceOf(QueryTerminatedException.class);
  }

  @Test
  void aTerminatedStatementStopsTheCopyOfItsAllowList() {
    create("NONE", "", 300);
    final int bucket = rids.getFirst().getBucketId() + 1;
    final Set<RID> elsewhere = new HashSet<>();
    for (int i = 0; i < ROWS; i++)
      elsewhere.add(db.newRID(bucket, i));
    final int[] read = new int[1];

    assertThatThrownBy(() -> terminating((guard, terminate) -> index().findNeighborsFromVector(query(), 5, BEAM, new HashSet<>(elsewhere) {
      @Override
      public Iterator<RID> iterator() {
        final Iterator<RID> members = super.iterator();
        return new Iterator<>() {
          @Override
          public boolean hasNext() {
            return members.hasNext();
          }

          @Override
          public RID next() {
            if (++read[0] == TERMINATED_AT)
              terminate.run();
            return members.next();
          }
        };
      }
    }, guard))).isInstanceOf(QueryTerminatedException.class);
    assertThat(read[0]).isBetween(TERMINATED_AT, TERMINATED_AT + CHECKED_EVERY);
  }

  @Test
  void aTerminatedStatementStopsTheCountOfTheDeltaRows() {
    create("NONE", "", 300);
    insert(ROWS, i -> 5_000f + i);

    assertThatThrownBy(() -> terminating((guard, terminate) -> {
      terminate.run();
      return index().search().countDeltaOnlyRows(index().mergedDelta(null), index().getOrdinalToVectorIdForTest(), guard);
    })).isInstanceOf(QueryTerminatedException.class);
  }

  @Test
  void aSearcherStoppedHalfwayIsNotHandedToTheNextSearch() {
    create("PRODUCT", ", \"pqSubspaces\": 4, \"pqClusters\": 64", ROWS);
    GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY.setValue(0f);
    GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY.setValue(0f);

    for (final int rerankOversample : new int[] { -1, 0 }) {
      final BiFunction<Set<RID>, WorkGuard, Object> search = (allowed, guard) -> rerankOversample < 0 ?
          index().findNeighborsFromVector(query(), 5, ROWS, allowed, guard) :
          index().findNeighborsFromVectorApproximate(query(), 5, ROWS, rerankOversample, allowed, guard);
      final int pooled = index().searchCaches().getSearcherPool().size();
      search.apply(new HashSet<>(rids.subList(0, ROWS - 1)), WorkGuard.forCommandDeadline(null));
      assertThat(index().searchCaches().getSearcherPool().size()).as("one that ended its walk is").isEqualTo(1);
      assertStops("the walk", rids.subList(0, ROWS - 1), rid -> true, search);
      assertThat(index().searchCaches().getSearcherPool().size()).as("pooled before: %d", pooled).isZero();
    }
  }

  // ------------------------------------------------------------------------------------------------- helpers

  /** {@code members} as a set that only tells whether a record is one, the {@code where} option of a search. */
  private static class Predicated extends AbstractSet<RID> implements PredicateRidSet {
    private final Set<RID> members;

    private Predicated(final Set<RID> members) {
      this.members = members;
    }

    @Override
    public boolean contains(final Object rid) {
      return members.contains(rid);
    }

    @Override
    public Iterator<RID> iterator() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int size() {
      return Integer.MAX_VALUE;
    }
  }

  private interface TerminableSearch {
    Object run(WorkGuard guard, Runnable terminate);
  }

  private Object terminating(final TerminableSearch search) {
    try (final RunningQuery statement = registry.register("db", "root", "test", null, "search", RunningQuery.Client.NONE)) {
      return search.run(WorkGuard.forCommandDeadline(null), () -> statement.terminate("root"));
    }
  }

  /** Terminates the statement while {@code search} tests the allow-list, and has it stop within one interval of the guard. */
  private void assertStops(final String plan, final Collection<RID> members, final Predicate<RID> counted,
      final BiFunction<Set<RID>, WorkGuard, Object> search) {
    final int[] tested = new int[1];
    assertThatThrownBy(() -> terminating((guard, terminate) -> search.apply(new HashSet<>(members) {
      @Override
      public boolean contains(final Object rid) {
        if (counted.test((RID) rid) && ++tested[0] == TERMINATED_AT)
          terminate.run();
        return super.contains(rid);
      }
    }, guard))).as(plan).isInstanceOf(QueryTerminatedException.class);
    assertThat(tested[0]).as(plan).isBetween(TERMINATED_AT, TERMINATED_AT + CHECKED_EVERY);
  }

  /** The positions a grouped search has to answer: the group cap applied to the live rows, nearest first. */
  private List<Float> expected(final int limit, final int groupSize, final Set<Object> onlyGroups, final float bound,
      final Predicate<RID> resolved) {
    final GroupAdmissionState groups =
        onlyGroups == null ? new GroupAdmissionState(limit, groupSize) : new GroupAdmissionState(onlyGroups, groupSize);
    return rids.stream().sorted(Comparator.comparing(rid -> distance(at.get(rid)))).takeWhile(rid -> distance(at.get(rid)) < bound)
        .filter(resolved).filter(rid -> groups.admit(group(rid))).map(at::get).toList();
  }

  private Object group(final RID rid) {
    return (int) (at.get(rid) / 3) % 20;
  }

  private static float distance(final float position) {
    return (position - QUERY_AT) * (position - QUERY_AT);
  }

  private static double squared(final float[] a, final float[] b) {
    double sum = 0;
    for (int i = 0; i < a.length; i++)
      sum += (a[i] - b[i]) * (a[i] - b[i]);
    return sum;
  }

  private List<Float> positions(final List<Pair<RID, Float>> answer) {
    return answer.stream().map(neighbor -> at.get(neighbor.getFirst())).toList();
  }

  private float[] query() {
    return vector(QUERY_AT);
  }

  private float[] vector(final float position) {
    final float[] vector = new float[dimensions];
    if (scattered) {
      final Random random = new Random(Float.floatToIntBits(position));
      for (int i = 0; i < dimensions; i++)
        vector[i] = (float) random.nextGaussian();
      return vector;
    }
    vector[0] = position;
    vector[1] = 1f;
    return vector;
  }

  private long stat(final String name) {
    return index().getStats().getOrDefault(name, 0L);
  }

  private LSMVectorIndex index() {
    return (LSMVectorIndex) ((TypeIndex) db.getSchema().getIndexByName("Doc[vector]")).getIndexesOnBuckets()[0];
  }

  private void create(final String quantization, final String metadata, final int rows) {
    create(quantization, metadata, rows, "EUCLIDEAN");
  }

  private void create(final String quantization, final String metadata, final int rows, final String similarity) {
    create(quantization, metadata, rows, similarity, true);
  }

  /** One row at each position {@code 0..rows-1}, and the graph of them when {@code build}. */
  private void create(final String quantization, final String metadata, final int rows, final String similarity, final boolean build) {
    scattered = !quantization.equals("NONE");
    dimensions = scattered ? scatteredDimensions : 8;
    db = factory.create();
    db.transaction(() -> {
      db.getSchema().createDocumentType("Doc", 1).createProperty("vector", Type.ARRAY_OF_FLOATS);
      db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + dimensions + ", \"similarity\": \""
          + similarity + "\", \"quantization\": \"" + quantization + "\"" + metadata + " }");
    });
    insert(rows, i -> (float) i);
    if (build)
      index().buildVectorGraphNow();
  }

  private List<RID> insert(final int rows, final Function<Integer, Float> position) {
    final int first = rids.size();
    db.transaction(() -> {
      for (int i = 0; i < rows; i++) {
        final RID rid = db.newDocument("Doc").set("vector", vector(position.apply(i))).save().getIdentity();
        at.put(rid, position.apply(i));
        rids.add(rid);
      }
    });
    return List.copyOf(rids.subList(first, rids.size()));
  }
}
