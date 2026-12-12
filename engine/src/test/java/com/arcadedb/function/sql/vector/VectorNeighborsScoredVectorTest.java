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

import com.arcadedb.TestHelper;
import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.RID;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15392: a vector search scores a vector, maps it to its RID and hands the RID on, and the record is read later. A commit in
 * between can delete the record and give its RID to another one, or give the record another vector, and the row then paired the
 * record it read with the distance of a vector that record does not have. The neighbour now remembers the vector it was scored by,
 * and whoever reads the record asks, after the read, whether that vector is still the record's
 * ({@link LSMVectorIndex#isStillRanked}): from the moment the vector was scored, across a compaction, and in the functions that take
 * the record off a row of {@code vector.neighbors}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class VectorNeighborsScoredVectorTest extends TestHelper {
  private static final int DIMENSIONS  = 16;
  private static final int REPLACEMENT = 1_000;

  /** The search hands on what it scored: a neighbour is ranked until a commit takes its vector from its RID. */
  @Test
  void aNeighbourIsRankedUntilItsVectorLeavesItsRecord() {
    createDocs(30);
    indexOf().buildVectorGraphNow();

    final List<Pair<RID, Float>> neighbours = indexOf().findNeighborsFromVector(vectorOfPid(29), 10);
    assertThat(neighbours).hasSize(10).allSatisfy(n -> assertThat(LSMVectorIndex.isStillRanked(n)).isTrue());
    // to every other reader a neighbour is the pair it always was
    final Pair<RID, Float> nearest = neighbours.getFirst();
    assertThat(nearest).isEqualTo(new Pair<>(nearest.getFirst(), nearest.getSecond()));
    assertThat(new Pair<>(nearest.getFirst(), nearest.getSecond())).isEqualTo(nearest).hasSameHashCodeAs(nearest);
    // a pair no search made remembers no vector, and is taken as ranked
    assertThat(LSMVectorIndex.isStillRanked(new Pair<>(nearest.getFirst(), 0.0f))).isTrue();

    assertThat(LSMVectorIndex.followRankedRecord(nearest)).isSameAs(nearest);

    replaceRecordAt(nearest.getFirst());
    assertThat(LSMVectorIndex.isStillRanked(nearest)).as("the RID is of another record now").isFalse();
    assertThat(LSMVectorIndex.followRankedRecord(nearest)).as("the RID is of another record now").isNull();
    assertThat(LSMVectorIndex.canBeRankedAgain(nearest)).as("the record that took the RID has a vector").isTrue();

    final Pair<RID, Float> second = neighbours.get(1);
    database.transaction(() -> second.getFirst().asVertex().modify().set("payload", "updated").save());
    assertThat(LSMVectorIndex.isStillRanked(second)).as("an update that kept the vector").isTrue();
    database.transaction(() -> second.getFirst().asVertex().modify().set("vector", vectorOfPid(0)).save());
    assertThat(LSMVectorIndex.isStillRanked(second)).as("an update that gave the record another vector").isFalse();
    // the record is still the one ranked (issue #13229): followed to the vector it has now, at the distance it was ranked by
    final Pair<RID, Float> followed = LSMVectorIndex.followRankedRecord(second);
    assertThat(followed).isNotNull().isNotSameAs(second).isEqualTo(second);
    assertThat(LSMVectorIndex.isStillRanked(followed)).isTrue();
    database.transaction(() -> second.getFirst().asVertex().modify().set("vector", vectorOfPid(1)).save());
    assertThat(LSMVectorIndex.isStillRanked(followed)).isFalse();
    assertThat(LSMVectorIndex.followRankedRecord(second)).as("re-embedded twice").isNotNull();

    final Pair<RID, Float> third = neighbours.get(2);
    database.transaction(() -> third.getFirst().asVertex().delete());
    assertThat(LSMVectorIndex.followRankedRecord(third)).as("deleted").isNull();
    assertThat(LSMVectorIndex.canBeRankedAgain(third)).as("nothing took the RID").isFalse();

    // a delete of one record is no replacement of another: the re-embedded one is still followed
    assertThat(LSMVectorIndex.followRankedRecord(second)).isNotNull();
    assertThat(neighbours.subList(3, 10)).allSatisfy(n -> assertThat(LSMVectorIndex.followRankedRecord(n)).isSameAs(n));
  }

  /** A record re-embedded and then deleted, its RID taken by another: the update before the delete does not hide the delete. */
  @Test
  void aRecordReEmbeddedAndThenReplacedIsNotFollowed() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final Pair<RID, Float> nearest = indexOf().findNeighborsFromVector(vectorOfPid(29), 1).getFirst();

    database.transaction(() -> nearest.getFirst().asVertex().modify().set("vector", vectorOfPid(1)).save());
    replaceRecordAt(nearest.getFirst());

    assertThat(LSMVectorIndex.followRankedRecord(nearest)).isNull();
    assertThat(LSMVectorIndex.canBeRankedAgain(nearest)).isTrue();
  }

  /** A compaction renumbers every vector id (issue #5870): the neighbour is followed through it, and through a second one. */
  @Test
  void aNeighbourIsFollowedThroughCompactions() throws Exception {
    createDocs(30);
    // the records holding the lowest ids go, so the compaction gives every other record a lower one
    database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE pid < 5"));
    indexOf().buildVectorGraphNow();

    final List<Pair<RID, Float>> neighbours = indexOf().findNeighborsFromVector(vectorOfPid(29), 10);
    assertThat(neighbours).hasSize(10);
    final Pair<RID, Float> replacedBefore = neighbours.get(1);
    final Pair<RID, Float> replacedBetween = neighbours.get(2);
    final Pair<RID, Float> replacedAfter = neighbours.get(3);
    final int[] idsBefore = indexOf().liveVectorIdsOf(neighbours.getFirst().getFirst());

    database.transaction(() -> replacedBefore.getFirst().asVertex().modify().set("vector", vectorOfPid(0)).save());
    compact();
    // self-check: the compaction renumbered the vectors
    assertThat(indexOf().liveVectorIdsOf(neighbours.getFirst().getFirst())).isNotEqualTo(idsBefore);

    assertThat(LSMVectorIndex.isStillRanked(neighbours.getFirst())).isTrue();
    assertThat(LSMVectorIndex.isStillRanked(replacedBefore)).as("re-embedded before the compaction").isFalse();
    assertThat(LSMVectorIndex.isStillRanked(replacedBetween)).isTrue();

    database.transaction(() -> replacedBetween.getFirst().asVertex().modify().set("vector", vectorOfPid(0)).save());
    database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE pid >= 5 AND pid < 8"));
    compact();
    database.transaction(() -> replacedAfter.getFirst().asVertex().modify().set("vector", vectorOfPid(0)).save());

    assertThat(LSMVectorIndex.isStillRanked(replacedBefore)).isFalse();
    assertThat(LSMVectorIndex.isStillRanked(replacedBetween)).as("re-embedded between the two compactions").isFalse();
    assertThat(LSMVectorIndex.isStillRanked(replacedAfter)).as("re-embedded after the two compactions").isFalse();
    for (final Pair<RID, Float> neighbour : neighbours.subList(4, 10))
      if (neighbour.getFirst().asVertex().getInteger("pid") >= 8)
        assertThat(LSMVectorIndex.isStillRanked(neighbour)).as("untouched, two compactions later").isTrue();
    assertThat(LSMVectorIndex.isStillRanked(neighbours.getFirst())).isTrue();
  }

  /**
   * The window the row could not see: the record is replaced after the search scored its vector and before the row is made. The
   * row is read when it is made here (a read listener), and the listener is where the replacement lands.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void sqlDoesNotAnswerARecordThatTookTheRidBetweenTheSearchAndItsRow() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final float[] query = vectorOfPid(29);
    final RID ranked = indexOf().findNeighborsFromVector(query, 1).getFirst().getFirst();

    final List<Result> rows = onFirstReadOf(ranked, () -> replaceRecordAt(ranked),
        () -> rows("SELECT pid, distance FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 30)))", query));

    // the replaced record costs a candidate, not a row of the answer: every record that is there is answered, by its own vector
    assertThat(rows).hasSize(30).extracting(r -> r.<Integer>getProperty("pid")).doesNotContain(29).doesNotContainNull()
        .contains(REPLACEMENT);
    assertThat(rows).filteredOn(r -> r.<Integer>getProperty("pid") == REPLACEMENT).singleElement()
        .satisfies(r -> assertThat(r.<Float>getProperty("distance")).as("the distance of the vector the record has")
            .isEqualTo(distanceOf(rows, 0)).isGreaterThan(0.0f));
  }

  /**
   * Issue #13229 still holds: a record an update re-embedded between the search and its row is the record the search ranked, and
   * is not missing from the answer.
   */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void sqlAnswersARecordReEmbeddedBetweenTheSearchAndItsRowByItsNewVector() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final float[] query = vectorOfPid(29);
    final RID ranked = indexOf().findNeighborsFromVector(query, 1).getFirst().getFirst();

    final List<Result> rows = onFirstReadOf(ranked,
        () -> database.transaction(() -> ranked.asVertex().modify().set("vector", vectorOfPid(0)).save()),
        () -> rows("SELECT pid, distance FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 30)))", query));

    assertThat(rows).hasSize(30).extracting(r -> r.<Integer>getProperty("pid")).contains(29).doesNotContainNull();

    // a filter naming only the record, asked for more than it holds: the index gave everything it had, and the record is still
    // answered
    final List<Result> filtered = onFirstReadOf(ranked,
        () -> database.transaction(() -> ranked.asVertex().modify().set("vector", vectorOfPid(1)).save()),
        () -> rows("SELECT pid, distance FROM (SELECT expand(vectorNeighbors('Doc[vector]', ?, 2, { filter: ['" + ranked + "'] })))",
            query));
    assertThat(filtered).singleElement().satisfies(r -> assertThat(r.<Integer>getProperty("pid")).isEqualTo(29));
  }

  /** The same window on {@code db.index.vector.queryNodes}, which reads every record it answers. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void cypherDoesNotAnswerARecordThatTookTheRidBetweenTheSearchAndItsRead() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final float[] query = vectorOfPid(29);
    final RID ranked = indexOf().findNeighborsFromVector(query, 1).getFirst().getFirst();

    final List<Result> rows = onFirstReadOf(ranked, () -> replaceRecordAt(ranked), () -> {
      final List<Result> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "CALL db.index.vector.queryNodes('Doc[vector]', 30, $q) YIELD node, score RETURN node.pid AS pid, score", Map.of("q", query))) {
        rs.forEachRemaining(out::add);
      }
      return out;
    });

    assertThat(rows).hasSize(30).extracting(r -> r.<Integer>getProperty("pid")).doesNotContain(29).doesNotContainNull()
        .contains(REPLACEMENT);
    // 1.0 is the score of the record the search ranked first, whose vector is the query
    assertThat(rows).filteredOn(r -> r.<Integer>getProperty("pid") == REPLACEMENT).singleElement()
        .satisfies(r -> assertThat(r.<Number>getProperty("score").floatValue()).as("the score of the vector the record has")
            .isLessThan(1.0f));
  }

  /** The Java select API reads every record it answers as well. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void theSelectApiDoesNotAnswerARecordThatTookTheRidBetweenTheSearchAndItsRead() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final float[] query = vectorOfPid(29);
    final RID ranked = indexOf().findNeighborsFromVector(query, 1).getFirst().getFirst();

    final Map<Integer, Float> distances = onFirstReadOf(ranked, () -> replaceRecordAt(ranked), () -> {
      final Map<Integer, Float> out = new LinkedHashMap<>();
      database.select().fromType("Doc").nearestTo("vector", query, 30).vertices()
          .forEach(result -> out.put(result.getDocument().getInteger("pid"), result.getDistance()));
      return out;
    });

    assertThat(distances).hasSize(30).doesNotContainKey(29).containsKey(REPLACEMENT);
    assertThat(distances.get(REPLACEMENT)).as("the distance of the vector the record has").isEqualTo(distances.get(0))
        .isGreaterThan(0.0f);
  }

  /** A compaction between the row and its read used to leave the row answering whatever it read. */
  @Test
  void aRowReadAfterACompactionIsStillToldFromARecordThatTookItsRid() throws Exception {
    createDocs(30);
    // the records holding the lowest ids go, so the compaction gives every other record a lower one. Their slots are taken again,
    // so the next insert takes the slot a delete frees
    database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE pid < 5"));
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.newVertex("Doc").set("pid", 100 + i, "payload", "", "vector", vectorOfPid(i)).save();
    });
    indexOf().buildVectorGraphNow();
    final List<ScoredRecordRow> rows = neighbours(vectorOfPid(29));
    final ScoredRecordRow replacedBefore = rows.getFirst();
    final ScoredRecordRow replacedAfter = rows.get(1);
    final ScoredRecordRow kept = rows.get(2);
    assertThat(rows).allSatisfy(row -> assertThat(isUnread(row)).isTrue());
    final int keptPid = kept.getRecord().getIdentity().asVertex().getInteger("pid");

    replaceRecordAt(replacedBefore.getRecord().getIdentity());
    compact();
    database.transaction(() -> replacedAfter.getRecord().getIdentity().asVertex().modify().set("vector", vectorOfPid(0)).save());

    assertThat(replacedBefore.get("pid")).as("replaced before the compaction").isNull();
    assertThat(replacedBefore.get(ScoredRecordRow.RECORD)).isNull();
    assertThat(replacedAfter.get("pid")).as("re-embedded after the compaction").isNull();
    assertThat(replacedAfter.get(ScoredRecordRow.RECORD)).isNull();
    assertThat(kept.get("pid")).as("untouched: the compaction is no replacement").isEqualTo(keptPid);
    assertThat(kept.get(ScoredRecordRow.RECORD)).isNotNull();
  }

  /**
   * {@code vector.fuse}, {@code vector.mmr} and {@code vector.rerank} take the record off a row of {@code vector.neighbors} and
   * hand it on in a row of their own: one that took the RID since the search is no candidate.
   */
  @Test
  void theFunctionsOverNeighbourRowsDropARecordThatTookTheRid() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final float[] query = vectorOfPid(29);

    final List<ScoredRecordRow> fused = neighbours(query);
    final List<ScoredRecordRow> diversified = neighbours(query);
    final List<ScoredRecordRow> reranked = neighbours(query);
    final List<ScoredRecordRow> copied = neighbours(query);
    final RID ranked = fused.getFirst().getRecord().getIdentity();
    assertThat(isUnread(fused.getFirst())).isTrue();

    replaceRecordAt(ranked);

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);

    assertThat(pidsOf(new SQLFunctionVectorFuse().execute(null, null, null, new Object[] { fused, fused, Map.of("limit", 10) }, context)))
        .as("vector.fuse").hasSize(9).doesNotContain(REPLACEMENT).doesNotContainNull();
    assertThat(pidsOf(new SQLFunctionVectorMmr().execute(null, null, null,
        new Object[] { diversified, "vector", Map.of("lambda", 0.5, "k", 10) }, context)))
        .as("vector.mmr").hasSize(9).doesNotContain(REPLACEMENT).doesNotContainNull();
    assertThat(pidsOf(new SQLFunctionVectorRerank().execute(null, null, null, new Object[] { reranked, query, "vector", 10 }, context)))
        .as("vector.rerank").hasSize(9).doesNotContain(REPLACEMENT).doesNotContainNull();

    // a copy of a row that found its record replaced carries the verdict, and is not loaded by its RID either
    final List<Map<String, Object>> copies = new ArrayList<>();
    for (final ScoredRecordRow row : copied)
      copies.add(new LinkedHashMap<>(row));
    assertThat(copies.getFirst()).containsEntry(ScoredRecordRow.RECORD, null);
    assertThat(pidsOf(new SQLFunctionVectorFuse().execute(null, null, null, new Object[] { copies, copies, Map.of("limit", 10) }, context)))
        .as("vector.fuse over copies of the rows").hasSize(9).doesNotContain(REPLACEMENT).doesNotContainNull();
  }

  /**
   * A source row that says its record was replaced does not hide the record another source carries for the same RID, ranked by
   * its own vector: {@code vector.fuse} answers it whichever of the two sources comes first.
   */
  @Test
  void fuseKeepsTheRecordALaterSourceCarriesForAReplacedOne() {
    createDocs(30);
    indexOf().buildVectorGraphNow();

    final List<ScoredRecordRow> stale = neighbours(vectorOfPid(29));
    replaceRecordAt(stale.getFirst().getRecord().getIdentity());
    final List<Map<String, Object>> verdicts = new ArrayList<>();
    for (final ScoredRecordRow row : stale)
      verdicts.add(new LinkedHashMap<>(row));
    // self-check: the first source says its record was replaced
    assertThat(verdicts.getFirst()).containsEntry(ScoredRecordRow.RECORD, null);

    // a search made after the replacement ranks the record that took the RID, by the vector it has
    final List<ScoredRecordRow> current = neighbours(vectorOfPid(0));
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    assertThat(pidsOf(current)).contains(REPLACEMENT);

    assertThat(pidsOf(new SQLFunctionVectorFuse().execute(null, null, null, new Object[] { current, verdicts, Map.of("limit", 30) }, context)))
        .as("the source that carries the record first").contains(REPLACEMENT).doesNotContainNull();
    assertThat(pidsOf(new SQLFunctionVectorFuse().execute(null, null, null, new Object[] { verdicts, current, Map.of("limit", 30) }, context)))
        .as("the source that says it was replaced first").contains(REPLACEMENT).doesNotContainNull();
  }

  /** An original stale row, not a copy of it, gives way to a later source that carries the record now at the RID. */
  @Test
  void fuseKeepsTheRecordALaterSourceCarriesForAnOriginalStaleRow() {
    createDocs(30);
    indexOf().buildVectorGraphNow();

    final List<ScoredRecordRow> stale = neighbours(vectorOfPid(29));
    replaceRecordAt(stale.getFirst().getRecord().getIdentity());
    final List<ScoredRecordRow> current = neighbours(vectorOfPid(0));
    assertThat(pidsOf(current)).contains(REPLACEMENT);

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    assertThat(pidsOf(new SQLFunctionVectorFuse().execute(null, null, null, new Object[] { current, stale, Map.of("limit", 30) }, context)))
        .as("the source that carries the record first").contains(REPLACEMENT).doesNotContainNull();
    assertThat(pidsOf(new SQLFunctionVectorFuse().execute(null, null, null, new Object[] { stale, current, Map.of("limit", 30) }, context)))
        .as("the original stale row first").contains(REPLACEMENT).doesNotContainNull();
  }

  /** The functions keep a record whose update kept its vector, and read the update. */
  @Test
  void theFunctionsOverNeighbourRowsKeepARecordThatKeptItsVector() {
    createDocs(30);
    indexOf().buildVectorGraphNow();
    final List<ScoredRecordRow> rows = neighbours(vectorOfPid(29));
    final RID ranked = rows.getFirst().getRecord().getIdentity();

    database.transaction(() -> ranked.asVertex().modify().set("payload", "updated").save());

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final List<?> fused = (List<?>) new SQLFunctionVectorFuse().execute(null, null, null,
        new Object[] { rows, rows, Map.of("limit", 10) }, context);
    assertThat(pidsOf(fused)).hasSize(10).contains(29);
    assertThat(fused).filteredOn(row -> Integer.valueOf(29).equals(((Map<?, ?>) row).get("pid"))).singleElement()
        .satisfies(row -> assertThat(((Map<?, ?>) row).get("payload")).isEqualTo("updated"));
  }

  private static List<Object> pidsOf(final Object rows) {
    final List<Object> pids = new ArrayList<>();
    for (final Object row : (List<?>) rows)
      pids.add(((Map<?, ?>) row).get("pid"));
    return pids;
  }

  private static float distanceOf(final List<Result> rows, final int pid) {
    for (final Result row : rows)
      if (Integer.valueOf(pid).equals(row.<Integer>getProperty("pid")))
        return row.<Float>getProperty("distance");
    throw new AssertionError("no row of pid " + pid);
  }

  /**
   * Runs {@code search} with a listener that runs {@code write} the first time the search reads the record at {@code target}:
   * after the index scored its vector, before the read. The write commits on another thread, as a concurrent writer does.
   */
  private <T> T onFirstReadOf(final RID target, final Runnable write, final Supplier<T> search) {
    final AtomicBoolean replaced = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final BeforeRecordReadListener listener = rid -> {
      if (rid.equals(target) && replaced.compareAndSet(false, true)) {
        final Thread writer = new Thread(() -> {
          try {
            write.run();
          } catch (final Throwable e) {
            failure.set(e);
          }
        });
        writer.start();
        try {
          writer.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      return true;
    };
    database.getEvents().registerListener(listener);
    final T answer;
    try {
      answer = search.get();
    } finally {
      database.getEvents().unregisterListener(listener);
    }
    assertThat(failure.get()).as("the concurrent write").isNull();
    // self-check: the search did read the record, and the write landed under it
    assertThat(replaced.get()).as("the search read the ranked record").isTrue();
    return answer;
  }

  /** Deletes the record at {@code rid} and inserts another, of another vector, that takes the RID. */
  private void replaceRecordAt(final RID rid) {
    database.transaction(() -> rid.asVertex().delete());
    final RID[] taken = new RID[1];
    database.transaction(() -> taken[0] = database.newVertex("Doc").set("pid", REPLACEMENT, "payload", "", "vector", vectorOfPid(0)).save()
        .getIdentity());
    // self-check: the insert took the RID of the record the search ranked
    assertThat(taken[0]).isEqualTo(rid);
  }

  private void compact() throws Exception {
    indexOf().scheduleCompaction();
    assertThat(indexOf().compact()).isTrue();
  }

  private void createDocs(final int count) {
    database.command("sql", "CREATE VERTEX TYPE Doc BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Doc.pid INTEGER");
    database.command("sql", "CREATE PROPERTY Doc.payload STRING");
    database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
    database.command("sql",
        "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS + ", \"similarity\": \"EUCLIDEAN\" }");
    final Random random = new Random(42);
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newVertex("Doc").set("pid", i, "payload", "", "vector", vector(random)).save();
    });
  }

  private List<ScoredRecordRow> neighbours(final float[] q) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final Object result = new SQLFunctionVectorNeighbors().execute(null, null, null, new Object[] { "Doc[vector]", q, 10 }, context);
    final List<ScoredRecordRow> rows = new ArrayList<>();
    for (final Object row : (List<?>) result)
      rows.add((ScoredRecordRow) row);
    return rows;
  }

  private List<Result> rows(final String sql, final float[] q) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql, q)) {
      rs.forEachRemaining(rows::add);
    }
    return rows;
  }

  private LSMVectorIndex indexOf() {
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[vector]")).getIndexesOnBuckets()[0];
  }

  private static boolean isUnread(final ScoredRecordRow row) {
    return ((BaseRecord) row.getRecord()).getBuffer() == null;
  }

  private static float[] vector(final Random random) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = random.nextFloat();
    return v;
  }

  /** The vector {@link #createDocs} gives the record of {@code pid}. */
  private static float[] vectorOfPid(final int pid) {
    final Random random = new Random(42);
    float[] v = null;
    for (int i = 0; i <= pid; i++)
      v = vector(random);
    return v;
  }
}
