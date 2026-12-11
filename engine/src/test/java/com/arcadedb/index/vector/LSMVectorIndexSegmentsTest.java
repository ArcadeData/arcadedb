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

import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.executor.WorkGuard;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class LSMVectorIndexSegmentsTest {
  private static final VectorTypeSupport        VTS        = VectorizationProvider.getInstance().getVectorTypeSupport();
  private static final int                      DIMENSIONS = 32;
  private static final int                      PER_SEG    = 1000;
  private static final VectorSimilarityFunction SIMILARITY = VectorSimilarityFunction.COSINE;

  @TempDir
  Path dir;

  private final Map<Integer, VectorFloat<?>>              byId     = new HashMap<>();
  private final List<LSMVectorIndexSegments.Segment>      opened   = new ArrayList<>();

  private final List<LSMVectorIndexSegments.BuildPool> pools = new ArrayList<>();

  @AfterEach
  void closeAll() throws Exception {
    for (final LSMVectorIndexSegments.Segment s : opened)
      s.close();
    for (final LSMVectorIndexSegments.BuildPool pool : pools)
      pool.shutdown();
  }

  /** A pool this test built, shut down once it ends. */
  private LSMVectorIndexSegments.BuildPool pool(final LSMVectorIndexSegments.BuildPool pool) {
    pools.add(pool);
    return pool;
  }

  private VectorFloat<?> randomVector(final Random rng) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = rng.nextFloat() - 0.5f;
    return VTS.createFloatVector(v);
  }

  /** Builds a segment whose ordinal i carries vector id firstId + i. */
  private LSMVectorIndexSegments.Segment segment(final int number, final int firstId, final long seed) throws Exception {
    final Random rng = new Random(seed);
    final List<VectorFloat<?>> vectors = new ArrayList<>();
    for (int i = 0; i < PER_SEG; i++)
      vectors.add(randomVector(rng));
    return segment(number, firstId, vectors);
  }

  /** Builds a segment over {@code vectors}, ordinal i carrying vector id firstId + i. */
  private LSMVectorIndexSegments.Segment segment(final int number, final int firstId, final List<VectorFloat<?>> vectors)
      throws Exception {
    final int count = vectors.size();
    final JVectorIncrementalBuildTest.InMemoryVectorValues values = new JVectorIncrementalBuildTest.InMemoryVectorValues(DIMENSIONS);
    final int[] ids = new int[count];
    for (int i = 0; i < count; i++) {
      values.addVector(i, vectors.get(i));
      ids[i] = firstId + i;
      byId.put(ids[i], vectors.get(i));
    }
    final LSMVectorIndexSegmentFile file = new LSMVectorIndexSegmentFile(dir.resolve("idx").toString(), number);
    final LSMVectorIndexSegmentFile.Written checksum;
    try (final GraphIndexBuilder builder = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(values, SIMILARITY),
        DIMENSIONS, 16, 100, 1.2f, 1.2f, false, true)) {
      for (int i = 0; i < count; i++)
        builder.addGraphNode(i, vectors.get(i));
      builder.cleanup();
      checksum = file.write(builder.getGraph(), values, ids, DIMENSIONS, SIMILARITY);
    }
    final LSMVectorIndexSegmentFile.Loaded loaded = file.load(DIMENSIONS, SIMILARITY, checksum.ids(), checksum.graph());
    assertThat(loaded).isNotNull();
    final LSMVectorIndexSegments.Segment segment = new LSMVectorIndexSegments.Segment(
        new LSMVectorIndexSegmentList.Entry(number, count, firstId, firstId + count - 1, checksum.ids(), checksum.graph()), loaded);
    opened.add(segment);
    return segment;
  }

  private static RID ridOf(final int id) {
    return new RID(1, id);
  }

  private List<Integer> bruteForce(final VectorFloat<?> query, final int k) {
    final List<Integer> all = new ArrayList<>(byId.keySet());
    all.sort(Comparator.comparingDouble((Integer id) -> SIMILARITY.compare(query, byId.get(id))).reversed());
    return all.subList(0, k);
  }

  private List<Integer> run(final LSMVectorIndexSegments segments, final VectorFloat<?> query, final int k,
      final IntPredicate live, final IntPredicate covered, final Set<RID> allowed) {
    final List<Integer> hits = new ArrayList<>();
    final Map<Integer, Float> scores = new HashMap<>();
    segments.search(segments.snapshot(), query, SIMILARITY, k, 4 * k, live, covered, allowed, LSMVectorIndexSegmentsTest::ridOf, null,
        (id, rid, score) -> {
          assertThat(rid).isEqualTo(ridOf(id));
          hits.add(id);
          scores.put(id, score);
        });
    hits.sort(Comparator.comparingDouble((Integer id) -> scores.get(id)).reversed());
    return hits;
  }

  // The graph search is approximate: asserts recall@10 >= 0.95 against brute force, not exact equality.
  @Test
  void searchReturnsTheExactTopKAcrossTwoSegments() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1), segment(2, 10_000, 2) });
    assertThat(segments.count()).isEqualTo(2);
    assertThat(segments.vectors()).isEqualTo(2L * PER_SEG);

    final Random rng = new Random(99);
    int found = 0;
    final int queries = 20;
    for (int q = 0; q < queries; q++) {
      final VectorFloat<?> query = randomVector(rng);
      final Set<Integer> expected = new HashSet<>(bruteForce(query, 10));
      final List<Integer> actual = run(segments, query, 10, id -> true, id -> false, null);
      // each segment returns its own k, the merged top 10 is the best 10 of them; an id is credited once however often it came back
      final List<Integer> top = actual.subList(0, 10);
      assertThat(top).as("query %d", q).doesNotHaveDuplicates();
      for (final Integer id : new HashSet<>(top))
        if (expected.contains(id))
          found++;
    }
    assertThat(found / (double) (queries * 10)).isGreaterThanOrEqualTo(0.95);
  }

  @Test
  void coveredAndDeadIdsAreSkipped() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1) });
    final VectorFloat<?> query = byId.get(500);

    assertThat(run(segments, query, 5, id -> true, id -> false, null)).contains(500);
    assertThat(run(segments, query, 5, id -> id != 500, id -> false, null)).doesNotContain(500);
    assertThat(run(segments, query, 5, id -> true, id -> id == 500, null)).doesNotContain(500);
    assertThat(run(segments, query, 5, id -> id % 2 == 0, id -> false, null)).allMatch(id -> id % 2 == 0).isNotEmpty();
  }

  // The tombstoned Segment shares the graph, reader, searcher pool and closed flag of the original (withIds); only the original is closed
  // in teardown, which closes them once.
  @Test
  void negativeIdsAreTombstonesAndNeverReachTheLivenessCheck() throws Exception {
    final LSMVectorIndexSegments.Segment seg = segment(1, 0, 1);
    final int[] ids = seg.loaded.ordinalToVectorId().clone();
    ids[500] = -1;
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    final LSMVectorIndexSegments.Segment tombstoned = seg.withIds(seg.entry, ids);
    segments.publish(new LSMVectorIndexSegments.Segment[] { tombstoned });

    final List<Integer> hits = run(segments, byId.get(500), 5, id -> {
      assertThat(id).isGreaterThanOrEqualTo(0);
      return true;
    }, id -> false, null);
    assertThat(hits).doesNotContain(500).isNotEmpty();
  }

  /**
   * A compaction renumbers a segment's ids (issue #13954): dead ones become -1 and the live ones are reissued, ascending. The id array
   * is no longer binary searchable, so the member read goes through the segment's own lookup and finds each member at its ordinal.
   */
  @Test
  void memberReadsFindRenumberedIdsPastTombstones() throws Exception {
    final LSMVectorIndexSegments.Segment seg = segment(1, 100, 1);
    // Ordinals 0, 7 and 500 die; every other id is reissued densely from 0 in ordinal order, as a compaction does
    final int[] renumbered = new int[PER_SEG];
    final Map<Integer, VectorFloat<?>> vectorOfNewId = new HashMap<>();
    for (int ordinal = 0, next = 0; ordinal < PER_SEG; ordinal++)
      if (ordinal == 0 || ordinal == 7 || ordinal == 500)
        renumbered[ordinal] = -1;
      else {
        vectorOfNewId.put(next, byId.get(100 + ordinal));
        renumbered[ordinal] = next++;
      }
    final LSMVectorIndexSegments.Segment remapped = seg.withIds(
        new LSMVectorIndexSegmentList.Entry(1, PER_SEG, 0, PER_SEG - 4, 0L, 0L), renumbered);

    assertThat(remapped.ordinalOf(-1)).as("a tombstone is no id").isEqualTo(-1);
    assertThat(remapped.ordinalOf(0)).isEqualTo(1);
    assertThat(remapped.ordinalOf(6)).isEqualTo(8);
    assertThat(remapped.ordinalOf(PER_SEG - 4)).isEqualTo(PER_SEG - 1);
    assertThat(remapped.ordinalOf(PER_SEG - 3)).as("past the live ids").isEqualTo(-1);

    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    final int[] members = { 0, 6, 498, PER_SEG - 4, PER_SEG + 50 };
    final VectorFloat<?> query = byId.get(100 + 1);
    final Map<Integer, Float> scored = new HashMap<>();
    segments.collectMembers(new LSMVectorIndexSegments.Segment[] { remapped }, query, SIMILARITY, members, members.length,
        id -> true, id -> false, LSMVectorIndexSegmentsTest::ridOf, null, (id, rid, score) -> scored.put(id, score));
    assertThat(scored.keySet()).as("members the segment holds").containsExactlyInAnyOrder(0, 6, 498, PER_SEG - 4);
    for (final Map.Entry<Integer, Float> e : scored.entrySet())
      assertThat(e.getValue()).as("score of member %d, read at its own ordinal", e.getKey())
          .isEqualTo(SIMILARITY.compare(query, vectorOfNewId.get(e.getKey())));
  }

  @Test
  void allowListFiltersByRid() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1) });
    final Set<RID> allowed = new HashSet<>();
    for (int id = 100; id < 110; id++)
      allowed.add(ridOf(id));

    final List<Integer> hits = run(segments, byId.get(500), 10, id -> true, id -> false, allowed);
    assertThat(hits).isNotEmpty().allMatch(id -> id >= 100 && id < 110);
  }

  @Test
  void publishReplacesTheArrayAndClosesNothingStillSearched() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1) });
    final LSMVectorIndexSegments.Segment[] before = segments.snapshot();

    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(2, 10_000, 2) });

    assertThat(segments.snapshot()).isNotSameAs(before);
    assertThat(segments.count()).isEqualTo(1);
    final List<Integer> hits = new ArrayList<>();
    segments.search(before, byId.get(10), SIMILARITY, 5, 20, id -> true, id -> false, null, LSMVectorIndexSegmentsTest::ridOf, null,
        (id, rid, score) -> hits.add(id));
    assertThat(hits).contains(10);
  }

  @Test
  void closeIsIdempotent() throws Exception {
    final LSMVectorIndexSegments.Segment seg = segment(1, 0, 1);
    seg.close();
    seg.close();
  }

  @Test
  void classifyDropsOnlySegmentsWhoseEveryIdIsCoveredOrDead() throws Exception {
    final LSMVectorIndexSegments.Segment covered = segment(1, 0, 1);
    final LSMVectorIndexSegments.Segment partly = segment(2, 10_000, 2);
    final LSMVectorIndexSegments.Segment untouched = segment(3, 20_000, 3);

    // Ids below 10,500 covered or dead, the rest uncovered and live
    final LSMVectorIndexSegments.Classified classified = LSMVectorIndexSegments.classify(
        new LSMVectorIndexSegments.Segment[] { covered, partly, untouched }, id -> id < 10_500);

    assertThat(classified.drop()).containsExactly(covered);
    assertThat(classified.keep()).containsExactly(partly, untouched);
  }

  @Test
  void classifyKeepsEverythingWhenNothingIsCovered() throws Exception {
    final LSMVectorIndexSegments.Segment[] current = { segment(1, 0, 1) };
    final LSMVectorIndexSegments.Classified classified = LSMVectorIndexSegments.classify(current, id -> false);
    assertThat(classified.drop()).isEmpty();
    assertThat(classified.keep()).containsExactly(current);
  }

  @Test
  void mergeVictimsAreTheSmallestSegments() {
    final LSMVectorIndexSegments.Segment[] current = new LSMVectorIndexSegments.Segment[6];
    final int[] counts = { 500, 100, 300, 100, 900, 200 };
    for (int i = 0; i < counts.length; i++)
      // Only the entry counts here: a stub with no graph, never searched nor closed
      current[i] = new LSMVectorIndexSegments.Segment(new LSMVectorIndexSegmentList.Entry(i, counts[i], 0, 0, 0L, 0L),
          new LSMVectorIndexSegmentFile.Loaded(null, null, new int[0]));

    // Six segments down to two: five merged into one, the largest left alone
    final LSMVectorIndexSegments.Segment[] victims = LSMVectorIndexSegments.mergeVictims(current, 2, Long.MAX_VALUE);
    assertThat(victims).containsExactly(current[1], current[3], current[5], current[2], current[0]);
    assertThat(LSMVectorIndexSegments.mergeVictims(current, 6, Long.MAX_VALUE)).as("already at the target").isEmpty();
    assertThat(LSMVectorIndexSegments.mergeVictims(current, 5, Long.MAX_VALUE)).as("at least two are merged").hasSize(2);
    // The vector bound stops the pick first: 100 + 100 + 200 = 400, and the next (300) would take it past 500
    assertThat(LSMVectorIndexSegments.mergeVictims(current, 2, 500)).containsExactly(current[1], current[3], current[5]);
    // Never fewer than two, whatever the bound
    assertThat(LSMVectorIndexSegments.mergeVictims(current, 2, 1)).containsExactly(current[1], current[3]);
  }

  /**
   * Two instances on one base (a schema-reload successor, a reopened database) never get the same segment number, whatever the
   * {@code .vecsegs} each of them read says: a publish of one could otherwise rename over the files the other published.
   */
  @Test
  void segmentNumbersAreReservedOncePerBaseAcrossInstances() {
    final String base = dir.resolve("reserved").toString();
    assertThat(LSMVectorIndexSegments.reserveNumber(base, 0)).isEqualTo(0);
    // A second instance that read the same stale list
    assertThat(LSMVectorIndexSegments.reserveNumber(base, 0)).isEqualTo(1);
    // A list that says more than the counter wins
    assertThat(LSMVectorIndexSegments.reserveNumber(base, 7)).isEqualTo(7);
    assertThat(LSMVectorIndexSegments.reserveNumber(base, 3)).isEqualTo(8);
    assertThat(LSMVectorIndexSegments.nextNumber(base, 0)).as("the counter to persist").isEqualTo(9);
    assertThat(LSMVectorIndexSegments.reserveNumber(dir.resolve("other").toString(), 0)).as("another base").isEqualTo(0);
  }

  @Test
  void theOpenSweepSparesListedFilesAndWritersInFlight() throws Exception {
    final String base = dir.resolve("swept").toString();
    final int listed = LSMVectorIndexSegments.reserveNumber(base, 0);
    final int inFlight = LSMVectorIndexSegments.reserveNumber(base, 0);
    final int orphan = LSMVectorIndexSegments.reserveNumber(base, 0);
    LSMVectorIndexSegments.releaseNumber(base, listed);
    LSMVectorIndexSegments.releaseNumber(base, orphan);
    new LSMVectorIndexSegmentList(base).write(new LSMVectorIndexSegmentList.Content(3,
        List.of(new LSMVectorIndexSegmentList.Entry(listed, 1, 0, 0, 0L, 0L)), 7));

    final List<Path> kept = new ArrayList<>();
    final List<Path> deleted = new ArrayList<>();
    for (final int number : new int[] { listed, inFlight, orphan })
      for (final String ext : new String[] { LSMVectorIndexSegmentFile.GRAPH_EXT, LSMVectorIndexSegmentFile.IDS_EXT }) {
        final Path finalName = Path.of(base + "." + number + "." + ext);
        final Path staged = Path.of(base + "." + number + "." + ext + ".77-1.tmp");
        Files.write(finalName, new byte[] { 1 });
        Files.write(staged, new byte[] { 1 });
        if (number == inFlight) {
          kept.add(finalName);
          kept.add(staged);
        } else if (number == listed) {
          kept.add(finalName);
          deleted.add(staged);
        } else {
          deleted.add(finalName);
          deleted.add(staged);
        }
      }
    // Not segment files of this base
    final Path otherBase = Path.of(base + "x." + orphan + "." + LSMVectorIndexSegmentFile.GRAPH_EXT);
    final Path notASegment = Path.of(base + "." + orphan + "." + LSMVectorIndexSegmentFile.GRAPH_EXT + "x");
    Files.write(otherBase, new byte[] { 1 });
    Files.write(notASegment, new byte[] { 1 });
    kept.add(otherBase);
    kept.add(notASegment);

    assertThat(LSMVectorIndexSegments.sweepOrphanFiles(base)).as("files swept").isEqualTo(deleted.size());
    for (final Path path : kept)
      assertThat(path).as("kept").exists();
    for (final Path path : deleted)
      assertThat(path).as("swept").doesNotExist();

    // Once its writer ended without listing it, the in-flight number's files are orphans too
    LSMVectorIndexSegments.releaseNumber(base, inFlight);
    assertThat(LSMVectorIndexSegments.sweepOrphanFiles(base)).isEqualTo(4);
    assertThat(LSMVectorIndexSegments.isNumberInFlight(base, inFlight)).isFalse();
  }

  @Test
  void anUnreadableListStopsTheSweep() throws Exception {
    final String base = dir.resolve("unreadable").toString();
    Files.writeString(Path.of(base + "." + LSMVectorIndexSegmentList.FILE_EXT), "{ not json");
    final Path segment = Path.of(base + ".0." + LSMVectorIndexSegmentFile.GRAPH_EXT);
    Files.write(segment, new byte[] { 1 });
    assertThat(LSMVectorIndexSegments.sweepOrphanFiles(base)).isZero();
    assertThat(segment).exists();
  }

  @Test
  void segmentNumbersAreParsedFromFinalAndStagedNamesOnly() {
    assertThat(LSMVectorIndexSegments.segmentNumberOf("12.vecseg")).isEqualTo(12);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("12.vecsegord")).isEqualTo(12);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("3.vecseg.123-4.tmp")).isEqualTo(3);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("3.vecsegord.123-4.tmp")).isEqualTo(3);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("vecsegs")).isEqualTo(-1);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("vecsegs.tmp")).isEqualTo(-1);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("3.vecsegx")).isEqualTo(-1);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("3.vecseg.tmp")).isEqualTo(-1);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("3a.vecseg")).isEqualTo(-1);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("1234567890.vecseg")).isEqualTo(-1);
    assertThat(LSMVectorIndexSegments.segmentNumberOf("vecgraphfp")).isEqualTo(-1);
  }

  /**
   * A search whose deadline has passed stops at the segments too: the plain search and the member read check the guard per segment,
   * and a resumable walk checks it as it starts each segment's first walk, so no segment is walked or read past the deadline.
   */
  @Test
  void segmentSearchesStopAtAPassedDeadline() throws Exception {
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, 1), segment(2, 10_000, 2) });
    final VectorFloat<?> query = byId.get(10);
    final WorkGuard expired = WorkGuard.forDeadline("segment search test", System.currentTimeMillis() - 1);
    final List<Integer> offered = new ArrayList<>();

    assertThat(catchThrowable(() -> segments.search(segments.snapshot(), query, SIMILARITY, 5, 20, id -> true, id -> false, null,
        LSMVectorIndexSegmentsTest::ridOf, expired, (id, rid, score) -> offered.add(id)))).as("plain search")
        .isInstanceOf(TimeoutException.class);
    final int[] members = { 0, 1, 2, 10_000 };
    assertThat(catchThrowable(() -> segments.collectMembers(segments.snapshot(), query, SIMILARITY, members, members.length, id -> true,
        id -> false, LSMVectorIndexSegmentsTest::ridOf, expired, (id, rid, score) -> offered.add(id)))).as("member read")
        .isInstanceOf(TimeoutException.class);
    final LSMVectorIndexSegments.SegmentWalk walk = segments.openWalk(segments.snapshot(), query, SIMILARITY, id -> true, id -> false,
        null, LSMVectorIndexSegmentsTest::ridOf, null, expired);
    try {
      assertThat(catchThrowable(() -> walk.first(5, 20, (id, rid, score) -> offered.add(id)))).as("first walk")
          .isInstanceOf(TimeoutException.class);
    } finally {
      walk.close(false);
    }
    assertThat(offered).as("rows offered past the deadline").isEmpty();
  }

  /**
   * A walk whose result page is full drops, for good, a node that scores exactly as the worst row kept (JVector neither keeps it nor
   * puts it aside for a resumption), and never reaches a node no edge leads to: a walk that ran dry has not handed over every ordinal.
   * The scan of what the walk did not reach offers them, so every row is offered once. Eight copies of the query vector score alike,
   * four more than the first page holds.
   */
  @Test
  void theScanAfterAWalkThatRanDryOffersWhatTheWalkDroppedOrNeverReached() throws Exception {
    final Random rng = new Random(42);
    final VectorFloat<?> query = randomVector(rng);
    final List<VectorFloat<?>> vectors = new ArrayList<>();
    for (int i = 0; i < 8; i++)
      vectors.add(query.copy());
    for (int i = 0; i < 92; i++)
      vectors.add(randomVector(rng));
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, vectors) });

    final List<Integer> offered = new ArrayList<>();
    final LSMVectorIndexSegments.SegmentWalk walk = segments.openWalk(segments.snapshot(), query, SIMILARITY, id -> true, id -> false,
        null, LSMVectorIndexSegmentsTest::ridOf, null, null);
    try {
      walk.first(4, 4, (id, rid, score) -> offered.add(id));
      // Walked until it runs dry, a page of 4 at a time
      walk.deepenTo(-Float.MAX_VALUE, 4, (id, rid, score) -> offered.add(id));
      assertThat(walk.cutShort()).as("the walk ran dry").isFalse();
      walk.drainRest((id, rid, score) -> offered.add(id));
    } finally {
      walk.close(true);
    }
    assertThat(offered).as("rows offered").doesNotHaveDuplicates().hasSize(vectors.size());
  }

  /**
   * A vector the caller's scorer cannot score (a BINARY row whose one-bit code cannot be read) is offered neither by the walk nor by
   * the scan of what the walk left, as the buffer's scan and the main graph's candidates skip it: the walk must not hand it over with a
   * score the vector does not have. The walk runs dry, so it reaches every node, the unscorable one included.
   */
  @Test
  void aVectorTheScorerCannotScoreIsNeverOffered() throws Exception {
    final Random rng = new Random(7);
    final VectorFloat<?> query = randomVector(rng);
    final List<VectorFloat<?>> vectors = new ArrayList<>();
    for (int i = 0; i < 100; i++)
      vectors.add(randomVector(rng));
    final LSMVectorIndexSegments segments = new LSMVectorIndexSegments();
    segments.publish(new LSMVectorIndexSegments.Segment[] { segment(1, 0, vectors) });
    final int unscorable = 42;

    final Map<Integer, Float> offered = new HashMap<>();
    final LSMVectorIndexSegments.SegmentWalk walk = segments.openWalk(segments.snapshot(), query, SIMILARITY, id -> true, id -> false,
        null, LSMVectorIndexSegmentsTest::ridOf, id -> id == unscorable ? Float.NaN : SIMILARITY.compare(query, byId.get(id)), null);
    try {
      walk.first(4, 4, (id, rid, score) -> offered.put(id, score));
      walk.deepenTo(-Float.MAX_VALUE, 4, (id, rid, score) -> offered.put(id, score));
      walk.drainRest((id, rid, score) -> offered.put(id, score));
    } finally {
      walk.close(true);
    }
    assertThat(offered).as("rows offered").doesNotContainKey(unscorable).hasSize(vectors.size() - 1);
    for (final Map.Entry<Integer, Float> hit : offered.entrySet())
      assertThat(hit.getValue()).as("score of %d", hit.getKey()).isEqualTo(SIMILARITY.compare(query, byId.get(hit.getKey())));
  }

  /**
   * The executor of the build pool fails to start a worker for a reason other than a rejection (no native thread left): the
   * submission fails to the submitter and the admission it took is given back, so the pool does not lose its thread for good.
   */
  @Test
  void aSubmissionThatFailsGivesItsAdmissionBackAndEnds() {
    final LSMVectorIndexSegments.BuildPool pool = pool(new LSMVectorIndexSegments.BuildPool(1, r -> {
      throw new OutOfMemoryError("unable to create native thread");
    }));
    final AtomicInteger ran = new AtomicInteger();
    final AtomicInteger ended = new AtomicInteger();
    final Throwable failure = catchThrowable(() -> pool.trySubmit(ran::incrementAndGet, ended::incrementAndGet));

    assertThat(failure).as("the submission's failure reaches the submitter").isInstanceOf(OutOfMemoryError.class);
    assertThat(ran.get()).as("task runs").isZero();
    assertThat(ended.get()).as("worker end callbacks run").isZero();
    assertThat(pool.getPoolStats().queueCapacityRemaining()).as("admissions available after the failure").isEqualTo(1);
  }

  /** A thread count past what a fork-join pool can hold is clamped, rather than failing the class's static initialiser. */
  @Test
  void aThreadCountPastTheForkJoinLimitIsClamped() {
    final Throwable failure = catchThrowable(() -> pool(new LSMVectorIndexSegments.BuildPool(40_000)));
    assertThat(failure).as("a pool of 40,000 threads").isNull();
    assertThat(pool(new LSMVectorIndexSegments.BuildPool(40_000)).getPoolStats().queueCapacityRemaining()).as("admissions").isEqualTo(0x7fff);
    assertThat(pool(new LSMVectorIndexSegments.BuildPool(0)).getPoolStats().queueCapacityRemaining()).as("admissions of 0").isEqualTo(1);
  }

  /**
   * The executor queued the task and then failed to start a worker for it: its only worker timed out between the executor's look at the
   * worker count and its re-check. The submission fails to the submitter with its admission given back, so the queued task must never
   * run, nor give the admission back a second time, when a later submission starts a worker that drains the queue.
   */
  @Test
  void aTaskQueuedBeforeAFailedWorkerStartNeverRuns() throws Exception {
    final AtomicBoolean failNextThread = new AtomicBoolean();
    final AtomicReference<LSMVectorIndexSegments.BuildPool> poolRef = new AtomicReference<>();
    final CountDownLatch offering = new CountDownLatch(1);
    final AtomicBoolean holdNextOffer = new AtomicBoolean();
    final Object waiting = new Object();
    final AtomicInteger waitingRetries = new AtomicInteger();
    // The offer of the task waits for the worker to time out: the executor then re-checks, finds no worker and starts one, which fails
    final LinkedBlockingQueue<Runnable> queue = new LinkedBlockingQueue<>() {
      @Override
      public boolean offer(final Runnable task) {
        if (holdNextOffer.getAndSet(false)) {
          // Another submitter is refused while this submission holds the only admission: remembered, to be asked once it frees
          assertThat(poolRef.get().trySubmit(() -> {
          }, () -> {
          })).as("a submission while the admission is held").isFalse();
          poolRef.get().rememberRefusal(waiting, waitingRetries::incrementAndGet);
          offering.countDown();
          Awaitility.await().atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofMillis(5))
              .until(() -> poolRef.get().getPoolStats().poolSize() == 0);
        }
        return super.offer(task);
      }
    };
    final LSMVectorIndexSegments.BuildPool pool = pool(new LSMVectorIndexSegments.BuildPool(1, r -> {
      if (failNextThread.getAndSet(false))
        throw new OutOfMemoryError("unable to create native thread");
      final Thread t = new Thread(r, "test-segment-build");
      t.setDaemon(true);
      return t;
    }, 20, queue));
    poolRef.set(pool);

    // The first task's worker is still alive when the second is submitted: it is held in the end callback until the second is offered
    final CountDownLatch firstEnded = new CountDownLatch(1);
    assertThat(pool.trySubmit(() -> {
    }, () -> {
      firstEnded.countDown();
      try {
        offering.await(1, TimeUnit.MINUTES);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    })).isTrue();
    assertThat(firstEnded.await(1, TimeUnit.MINUTES)).isTrue();

    final AtomicInteger staleRan = new AtomicInteger();
    final AtomicInteger staleEnded = new AtomicInteger();
    holdNextOffer.set(true);
    failNextThread.set(true);
    final Throwable failure = catchThrowable(() -> pool.trySubmit(staleRan::incrementAndGet, staleEnded::incrementAndGet));
    assertThat(failure).as("the failed worker start reaches the submitter").isInstanceOf(OutOfMemoryError.class);
    assertThat(pool.getPoolStats().queueCapacityRemaining()).as("admissions after the failed submission").isEqualTo(1);
    // The admission the failed submission gave back is offered to the submitter refused meanwhile, as a task's end offers it
    assertThat(waitingRetries.get()).as("times the submitter refused meanwhile was asked again").isEqualTo(1);
    assertThat(pool.pendingCount()).as("submitters waiting for a thread").isZero();

    // A later submission starts a worker, which drains the queue too
    final CountDownLatch laterRan = new CountDownLatch(1);
    assertThat(pool.trySubmit(laterRan::countDown, () -> {
    })).isTrue();
    assertThat(laterRan.await(1, TimeUnit.MINUTES)).isTrue();
    Awaitility.await().atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofMillis(5))
        .until(() -> pool.getPoolStats().queueDepth() == 0 && pool.getPoolStats().activeThreads() == 0);

    assertThat(staleRan.get()).as("runs of the task whose submission failed").isZero();
    assertThat(staleEnded.get()).as("end callbacks of the task whose submission failed").isZero();
    assertThat(pool.getPoolStats().queueCapacityRemaining()).as("admissions once idle").isEqualTo(1);
  }

  /**
   * The verified bodies of a base follow its segments: a re-key carries them to the new base, a deleted segment's is forgotten, and
   * forgetting the base's numbers (a drop, the end of a re-key) leaves nothing of it.
   */
  @Test
  void verifiedBodiesMoveWithARekeyAndGoWithTheirSegments() {
    final String from = "target/verified-bodies-test/from";
    final String to = "target/verified-bodies-test/to";
    LSMVectorIndexSegments.bodyVerified(from, 3, 0xCAFEL);
    LSMVectorIndexSegments.bodyVerified(from, 4, 0xBEEFL);
    assertThat(LSMVectorIndexSegments.isBodyVerified(from, 3, 0xCAFEL)).isTrue();
    assertThat(LSMVectorIndexSegments.isBodyVerified(from, 3, 0xBEEFL)).as("same number, other bytes").isFalse();

    LSMVectorIndexSegments.moveVerifiedBodies(from, to);
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(from)).as("left at the old base").isZero();
    assertThat(LSMVectorIndexSegments.isBodyVerified(to, 4, 0xBEEFL)).as("carried to the new base").isTrue();

    LSMVectorIndexSegments.forgetVerifiedBody(to, 3);
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(to)).as("after one segment is deleted").isEqualTo(1);
    LSMVectorIndexSegments.forgetNumbers(to);
    assertThat(LSMVectorIndexSegments.verifiedBodiesForTest(to)).as("after the base is forgotten").isZero();
  }

  /**
   * A submitter retired (closed, dropped, superseded) while its refusal is being remembered: its forget() must not slip between the two
   * halves of the registration and leave the pool holding it in the refusal order, which the JVM-wide pool would keep until some
   * later task's end polled it.
   */
  @Test
  void aForgetDuringTheRegistrationOfARefusalLeavesNothingBehind() throws Exception {
    final LSMVectorIndexSegments.BuildPool pool = pool(new LSMVectorIndexSegments.BuildPool(1));
    final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch running = new CountDownLatch(1);
    // The thread stays busy, so the remembered retry is not run at once
    assertThat(pool.trySubmit(() -> {
      running.countDown();
      try {
        release.await(1, TimeUnit.MINUTES);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }, () -> {
    })).isTrue();
    assertThat(running.await(1, TimeUnit.MINUTES)).isTrue();

    final Object owner = new Object();
    final AtomicReference<Thread> forgetter = new AtomicReference<>();
    final AtomicReference<Thread.State> reached = new AtomicReference<>();
    pool.setWhileRememberingForTest(() -> {
      final Thread t = new Thread(() -> pool.forget(owner));
      forgetter.set(t);
      t.start();
      // Observed, not slept on: the registration stays paused until the forget is blocked on the lock the registration holds (the
      // atomic registration) or has finished inside the pause (a registration split in two halves). Either way the forget ran in the
      // window this test is about
      Awaitility.await().atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofMillis(5))
          .until(() -> t.getState() == Thread.State.BLOCKED || t.getState() == Thread.State.TERMINATED);
      reached.set(t.getState());
    });
    try {
      pool.rememberRefusal(owner, () -> {
      });
    } finally {
      pool.setWhileRememberingForTest(null);
    }
    assertThat(reached.get()).as("state of the forget while the registration was paused").isIn(Thread.State.BLOCKED, Thread.State.TERMINATED);
    forgetter.get().join(TimeUnit.MINUTES.toMillis(1));
    assertThat(forgetter.get().isAlive()).as("the forget ended").isFalse();
    assertThat(pool.remembers(owner)).as("the pool still references the forgotten submitter").isFalse();
    assertThat(pool.pendingCount()).as("submitters waiting for a thread").isZero();
    release.countDown();
  }

  /**
   * One thread, a submitter refused while it is busy: the refusal is remembered, and the worker that frees the thread asks that
   * submitter again before its own next turn, so a submitter that stops writing is not forgotten.
   */
  @Test
  void aRefusedSubmitterIsAskedAgainWhenTheThreadFrees() throws Exception {
    final LSMVectorIndexSegments.BuildPool pool = pool(new LSMVectorIndexSegments.BuildPool(1));
    final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch firstRunning = new CountDownLatch(1);
    assertThat(pool.trySubmit(() -> {
      firstRunning.countDown();
      try {
        release.await(1, TimeUnit.MINUTES);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }, () -> {
    })).isTrue();
    assertThat(firstRunning.await(1, TimeUnit.MINUTES)).isTrue();

    final Object owner = new Object();
    final AtomicInteger retries = new AtomicInteger();
    assertThat(pool.trySubmit(() -> {
    }, () -> {
    })).as("refused while the thread is busy").isFalse();
    pool.rememberRefusal(owner, retries::incrementAndGet);
    // Once per submitter, however often it is refused
    assertThat(pool.trySubmit(() -> {
    }, () -> {
    })).isFalse();
    pool.rememberRefusal(owner, retries::incrementAndGet);
    assertThat(pool.pendingCount()).as("submitters waiting for a thread").isEqualTo(1);

    release.countDown();
    Awaitility.await().atMost(Duration.ofMinutes(1)).pollInterval(Duration.ofMillis(5)).until(() -> retries.get() > 0);
    assertThat(retries.get()).as("times the refused submitter was asked again").isEqualTo(1);
    assertThat(pool.pendingCount()).as("submitters waiting for a thread").isZero();

    pool.shutdown();
    assertThat(pool.trySubmit(() -> {
    }, () -> {
    })).as("a submission to a pool shut down").isFalse();
    assertThat(pool.getPoolStats().queueCapacityRemaining()).as("admissions of a pool shut down").isEqualTo(1);
  }
}
