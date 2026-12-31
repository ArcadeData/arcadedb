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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.utility.LongRangeList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Direct tests for the machinery behind a Cypher label write, so a regression in it is localised here rather than
 * inferred from a failing query: the replacement chain a twice-relabelled node builds, the edges and edge
 * properties carried over to the new record, and the row values - plain, nested, and path-shaped - redirected onto
 * it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LabelReplacementsTest {
  private Database database;

  @BeforeEach
  void setUp() {
    database = new DatabaseFactory("./target/databases/test-label-replacements").create();
    database.getSchema().getOrCreateVertexType("A");
    database.getSchema().getOrCreateVertexType("B");
    database.getSchema().getOrCreateVertexType("C");
    database.getSchema().getOrCreateEdgeType("E");
    database.getSchema().buildEdgeType().withName("Light").withLightweight(true).create();
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  @Test
  void resolveFollowsAChainOfReplacements() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex original = database.newVertex("A").set("name", "n").save();

      final Vertex once = replacements.replace(original, "B");
      final Vertex twice = replacements.replace(once, "C");

      assertThat(replacements.resolve(original)).isSameAs(twice);
      assertThat(replacements.resolve(once)).isSameAs(twice);
      assertThat(replacements.resolve(twice)).isSameAs(twice);
      assertThat(twice.getTypeName()).isEqualTo("C");
      assertThat(twice.<String>get("name")).isEqualTo("n");
    });
  }

  @Test
  void resolveLeavesAnUntouchedVertexAlone() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex untouched = database.newVertex("A").save();

      assertThat(replacements.isEmpty()).isTrue();
      assertThat(replacements.resolve(untouched)).isSameAs(untouched);
      assertThat(replacements.resolve(null)).isNull();
    });
  }

  @Test
  void replaceCarriesEdgesAndTheirPropertiesOver() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex target = database.newVertex("A").set("name", "target").save();
      final MutableVertex other = database.newVertex("A").set("name", "other").save();
      target.newEdge("E", other, "w", 7);
      other.newEdge("E", target, "w", 9);
      target.newEdge("E", target, "w", 11);
      target.newEdge("Light", other);

      final Vertex replacement = replacements.replace(target, "B");

      assertThat(replacement.getTypeName()).isEqualTo("B");
      assertThat(edgeWeights(replacement, Vertex.DIRECTION.OUT)).containsExactlyInAnyOrder(7, 11, null);
      assertThat(edgeWeights(replacement, Vertex.DIRECTION.IN)).containsExactlyInAnyOrder(9, 11);
      // The self-loop is one edge, seen once from each side, not two.
      assertThat(replacement.countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(2);
    });
  }

  @Test
  void redirectRewritesPlainNestedAndPathShapedRowValues() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").set("name", "start").save();
      final MutableVertex end = database.newVertex("A").set("name", "end").save();
      final Edge edge = start.newEdge("E", end, "w", 1);

      final TraversalPath path = new TraversalPath(start);
      path.addStep(edge, end);

      final ResultInternal row = new ResultInternal();
      row.setProperty("n", start);
      row.setProperty("untouched", end);
      row.setProperty("r", edge);
      row.setProperty("p", path);
      row.setProperty("collected", List.of(start, end));
      row.setProperty("mapped", Map.of("k", start));
      row.setProperty("scalar", 42);

      final Vertex replacement = replacements.replace(start, "B");
      replacements.redirect(row);

      assertThat(row.<Vertex>getProperty("n")).isSameAs(replacement);
      assertThat(row.<Vertex>getProperty("untouched")).isSameAs(end);
      assertThat(row.<Edge>getProperty("r").getIdentity()).isNotEqualTo(edge.getIdentity());
      assertThat(row.<Edge>getProperty("r").<Integer>get("w")).isEqualTo(1);
      assertThat(row.<Integer>getProperty("scalar")).isEqualTo(42);

      final TraversalPath redirected = row.getProperty("p");
      assertThat(redirected.getVertices().get(0)).isSameAs(replacement);
      assertThat(redirected.getVertices().get(1)).isSameAs(end);
      assertThat(redirected.getEdges().get(0).getIdentity()).isEqualTo(row.<Edge>getProperty("r").getIdentity());

      assertThat(row.<List<Vertex>>getProperty("collected").get(0)).isSameAs(replacement);
      assertThat(row.<List<Vertex>>getProperty("collected").get(1)).isSameAs(end);
      assertThat(row.<Map<String, Vertex>>getProperty("mapped").get("k")).isSameAs(replacement);
    });
  }

  @Test
  void redirectRewritesALightweightEdgeOntoTheReplacement() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").set("name", "start").save();
      final MutableVertex end = database.newVertex("A").set("name", "end").save();
      final Edge light = start.newEdge("Light", end);

      final ResultInternal row = new ResultInternal();
      row.setProperty("r", light);

      final Vertex replacement = replacements.replace(start, "B");
      replacements.redirect(row);

      // A lightweight edge has no record to address, but its identity is the (type, out, in) triple - so the one
      // hanging off the replacement is a different edge, and the row has to be pointed at it.
      final Edge redirected = row.getProperty("r");
      assertThat(redirected).isNotSameAs(light);
      assertThat(redirected.getOut()).isEqualTo(replacement.getIdentity());
      assertThat(redirected.getIn()).isEqualTo(end.getIdentity());
      assertThat(light.getOut()).isNotEqualTo(replacement.getIdentity());
    });
  }

  @Test
  void redirectLeavesARowWithNothingToRewriteUntouched() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex vertex = database.newVertex("A").save();
      final List<Vertex> collected = List.of(vertex);

      final ResultInternal row = new ResultInternal();
      row.setProperty("n", vertex);
      row.setProperty("collected", collected);

      replacements.redirect(row);

      assertThat(row.<Vertex>getProperty("n")).isSameAs(vertex);
      // Nothing inside moved, so the list is the same instance rather than a rebuilt copy.
      assertThat(row.<List<Vertex>>getProperty("collected")).isSameAs(collected);
    });
  }

  @Test
  void distinctKeyAnswersTheValueItselfWhileNothingWasReplaced() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex vertex = database.newVertex("A").save();
      final List<Object> value = new ArrayList<>(List.of(vertex, new LinkedHashMap<>(Map.of("k", vertex))));

      assertThat(replacements.distinctKey(value)).isSameAs(value);
      assertThat(replacements.distinctKey(vertex)).isSameAs(vertex);
      assertThat(replacements.distinctKey(42)).isEqualTo(42);
    });
  }

  @Test
  void distinctKeyKeysAReplacedVertexByTheRidItStartedFromInsideListsAndMaps() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").set("name", "start").save();
      final MutableVertex end = database.newVertex("A").set("name", "end").save();
      final Vertex replacement = replacements.replace(start, "B");

      assertThat(replacements.distinctKey(replacement)).isEqualTo(start.getIdentity());
      assertThat(replacements.distinctKey(end)).isSameAs(end);
      assertThat(replacements.distinctKey(42)).isEqualTo(42);

      final Object list = replacements.distinctKey(new ArrayList<>(List.of(replacement, end)));
      assertThat(list).isInstanceOf(List.class);
      assertThat(list).isEqualTo(List.of(start.getIdentity(), end));

      final Object map = replacements.distinctKey(new LinkedHashMap<>(Map.of("k", replacement)));
      assertThat(map).isInstanceOf(Map.class);
      assertThat(map).isEqualTo(Map.of("k", start.getIdentity()));

      final Object nested = replacements.distinctKey(
          new ArrayList<>(List.of(new LinkedHashMap<>(Map.of("k", new ArrayList<>(List.of(replacement)))), new ArrayList<>(List.of(end)))));
      assertThat(nested).isInstanceOf(List.class);
      final List<?> nestedList = (List<?>) nested;
      assertThat(nestedList.get(0)).isEqualTo(Map.of("k", List.of(start.getIdentity())));
      assertThat(nestedList.get(1)).isEqualTo(List.of(end));
    });
  }

  @Test
  void distinctKeyKeysAReattachedEdgeByTheRidItStartedFrom() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").save();
      final MutableVertex end = database.newVertex("A").save();
      final Edge edge = start.newEdge("E", end, "w", 1);

      replacements.replace(start, "B");
      final ResultInternal row = new ResultInternal();
      row.setProperty("r", edge);
      replacements.redirect(row);
      final Edge reattached = row.getProperty("r");

      assertThat(reattached.getIdentity()).isNotEqualTo(edge.getIdentity());
      assertThat(replacements.distinctKey(reattached)).isEqualTo(edge.getIdentity());
      assertThat(replacements.distinctKey(edge)).isSameAs(edge);
      assertThat(replacements.distinctKey(new ArrayList<>(List.of(reattached)))).isEqualTo(List.of(edge.getIdentity()));
    });
  }

  @Test
  void distinctKeyLeavesAListOrMapHoldingNoReplacementAsItIs() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").save();
      final MutableVertex end = database.newVertex("A").save();
      replacements.replace(start, "B");

      final List<Object> list = new ArrayList<>(List.of(end, new ArrayList<>(List.of(end))));
      final Map<String, Object> map = new LinkedHashMap<>(Map.of("k", new LinkedHashMap<>(Map.of("e", end))));
      final LongRangeList range = new LongRangeList(0L, 1L, 10);

      assertThat(replacements.distinctKey(list)).isSameAs(list);
      assertThat(replacements.distinctKey(map)).isSameAs(map);
      assertThat(replacements.distinctKey(range)).isSameAs(range);
      assertThat(replacements.distinctKey(new ArrayList<>(List.of(range)))).isEqualTo(List.of(range));
    });
  }

  @Test
  void distinctKeyReadsAContainerHeldAtSeveralPositionsOnce() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").save();
      final Vertex replacement = replacements.replace(start, "B");

      // The list and the map each appear twice: the key of one is the one object, held at both positions
      final List<Object> sharedList = new ArrayList<>(List.of(replacement));
      final Map<String, Object> sharedMap = new LinkedHashMap<>(Map.of("k", replacement));
      final List<?> key = (List<?>) replacements.distinctKey(new ArrayList<>(Arrays.asList(sharedList, sharedList, sharedMap, sharedMap)));
      assertThat(key.get(0)).isSameAs(key.get(1));
      assertThat(key.get(2)).isSameAs(key.get(3));
      assertThat(key.get(0)).isEqualTo(List.of(start.getIdentity()));
      assertThat(key.get(2)).isEqualTo(Map.of("k", start.getIdentity()));

      // A map holding one map under two names, next to an entry that holds no replacement
      final Map<String, Object> outer = new LinkedHashMap<>();
      outer.put("left", sharedMap);
      outer.put("right", sharedMap);
      outer.put("scalar", 1);
      final Map<?, ?> outerKey = (Map<?, ?>) replacements.distinctKey(outer);
      assertThat(outerKey.get("left")).isSameAs(outerKey.get("right"));
      assertThat(outerKey.get("left")).isEqualTo(Map.of("k", start.getIdentity()));
      assertThat(outerKey.get("scalar")).isEqualTo(1);

      // The same, for containers that hold no replacement: both positions answer the container itself
      final List<Object> plainList = new ArrayList<>(List.of(1));
      final Map<String, Object> plainMap = new LinkedHashMap<>(Map.of("k", 1));
      final List<?> plainKey = (List<?>) replacements.distinctKey(new ArrayList<>(Arrays.asList(plainList, plainList, plainMap, plainMap)));
      assertThat(plainKey.get(0)).isSameAs(plainList);
      assertThat(plainKey.get(1)).isSameAs(plainList);
      assertThat(plainKey.get(2)).isSameAs(plainMap);
      assertThat(plainKey.get(3)).isSameAs(plainMap);
    });
  }

  @Test
  // A hang detector: a key read once per position of the value would never end
  @Timeout(60)
  void distinctKeyOfAValueHeldAtEveryPositionOfADeepValueEnds() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").save();
      final Vertex replacement = replacements.replace(start, "B");

      // 2^80 positions held by 80 containers: read once per container, the key is built at once
      Object value = new ArrayList<>(List.of(replacement));
      for (int i = 0; i < 80; i++)
        value = new ArrayList<>(Arrays.asList(value, value));

      Object key = replacements.distinctKey(value);
      for (int i = 0; i < 80; i++) {
        final List<?> level = (List<?>) key;
        assertThat(level.get(0)).isSameAs(level.get(1));
        key = level.get(0);
      }
      assertThat(key).isEqualTo(List.of(start.getIdentity()));
    });
  }

  @Test
  void restoreDiscardsReplacementsRecordedAfterTheSnapshot() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex first = database.newVertex("A").set("name", "first").save();
      final MutableVertex second = database.newVertex("A").set("name", "second").save();

      final Vertex firstReplacement = replacements.replace(first, "B");
      final LabelReplacements.Snapshot snapshot = replacements.copy();

      // Simulates issue #6367's finding: a failed, rolled-back MergeStep attempt records a replacement
      // (here, of `second`) that the retried attempt must not see - the vertex it points at was rolled
      // back along with everything else that attempt wrote.
      replacements.replace(second, "C");
      assertThat(replacements.resolve(second)).isNotSameAs(second);

      replacements.restore(snapshot);

      // The entry recorded before the snapshot survives the restore...
      assertThat(replacements.resolve(first)).isSameAs(firstReplacement);
      // ...but the one recorded after it is gone, exactly as if that attempt had never run.
      assertThat(replacements.resolve(second)).isSameAs(second);
    });
  }

  /**
   * Two parallel lightweight edges share their identity, the (type, out, in) triple, so re-attaching both puts the same key
   * twice and the second put overwrites the first. Undone oldest first, the restore would leave the first replacement behind.
   */
  @Test
  void restoreUndoesSeveralPutsOnOneKeyNewestFirst() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex start = database.newVertex("A").save();
      final MutableVertex end = database.newVertex("A").save();
      final Edge light = start.newEdge("Light", end);
      start.newEdge("Light", end);
      // Replaced before the snapshot, so the map is not empty after the restore and the edges are still looked up
      final MutableVertex other = database.newVertex("A").save();
      final Vertex otherReplacement = replacements.replace(other, "B");

      final LabelReplacements.Snapshot snapshot = replacements.copy();
      replacements.replace(start, "B");
      assertThat(replacements.resolveEdge(light)).isNotSameAs(light);

      replacements.restore(snapshot);
      replacements.release(snapshot);

      assertThat(replacements.resolveEdge(light)).isSameAs(light);
      assertThat(replacements.resolve(start)).isSameAs(start);
      assertThat(replacements.resolve(other)).isSameAs(otherReplacement);
    });
  }

  @Test
  void nestedSnapshotsRestoreInStackOrderAndTheJournalEmptiesWhenTheLastIsReleased() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex first = database.newVertex("A").save();
      final MutableVertex second = database.newVertex("A").save();

      final LabelReplacements.Snapshot outer = replacements.copy();
      final Vertex firstReplacement = replacements.replace(first, "B");
      final LabelReplacements.Snapshot inner = replacements.copy();
      replacements.replace(second, "C");

      replacements.restore(inner);
      assertThat(replacements.resolve(second)).isSameAs(second);
      assertThat(replacements.resolve(first)).isSameAs(firstReplacement);

      replacements.release(inner);
      // The outer snapshot is still live, so what was recorded since it stays journaled
      assertThat(replacements.journalSize()).isGreaterThan(0);
      replacements.restore(outer);
      assertThat(replacements.resolve(first)).isSameAs(first);
      assertThat(replacements.isEmpty()).isTrue();

      replacements.release(outer);
      assertThat(replacements.journalSize()).isZero();
    });
  }

  @Test
  void nothingIsJournaledWhileNoSnapshotIsLive() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex first = database.newVertex("A").save();
      final MutableVertex second = database.newVertex("A").save();

      replacements.replace(first, "B");
      assertThat(replacements.journalSize()).isZero();

      final LabelReplacements.Snapshot snapshot = replacements.copy();
      replacements.replace(second, "B");
      assertThat(replacements.journalSize()).isGreaterThan(0);

      replacements.release(snapshot);
      // A second release of the same snapshot is a no-op, and it cannot be restored any more
      replacements.release(snapshot);
      assertThat(replacements.journalSize()).isZero();
      final Vertex secondReplacement = replacements.resolve(second);
      assertThat(secondReplacement).isNotSameAs(second);
      assertThatThrownBy(() -> replacements.restore(snapshot)).isInstanceOf(IllegalStateException.class);
      assertThat(replacements.resolve(second)).isSameAs(secondReplacement);
    });
  }

  private boolean isHeld(final RID rid) {
    return ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).isPositionHeld(rid.getPosition());
  }

  private static List<Object> edgeWeights(final Vertex vertex, final Vertex.DIRECTION direction) {
    final List<Object> weights = new ArrayList<>();
    for (final Edge edge : vertex.getEdges(direction))
      weights.add(edge.get("w"));
    return weights;
  }

  /**
   * Batches of {@code CALL { ... } IN TRANSACTIONS} commit on their own, and the engine hands the slot a committed delete
   * freed to a later insert. A replacement created on the slot of a record replaced earlier in the statement would make
   * that RID name two records: an old binding of the replaced one and the new record could not be told apart, and either
   * resolve answered the wrong one or the two chains formed a cycle. A replacement never takes such a slot.
   */
  @Test
  // A hang detector: a RID naming two records let resolve() follow a cycle forever
  @Timeout(60)
  void aReplacementNeverTakesTheSlotOfARecordReplacedEarlierInTheStatement() {
    final LabelReplacements replacements = new LabelReplacements();
    final Vertex[] original = new Vertex[1];
    database.transaction(() -> original[0] = database.newVertex("A").set("name", "old").save());
    final RID freed = original[0].getIdentity();

    // Batch 1 relabels it A -> B and commits: the original's slot in A's bucket is free
    final Vertex[] firstReplacement = new Vertex[1];
    database.transaction(() -> firstReplacement[0] = replacements.replace(original[0], "B"));

    // The freed slot is held while the map can answer for it: no new A vertex takes it
    database.begin();
    final RID probe = database.newVertex("A").save().getIdentity();
    database.rollback();
    assertThat(probe).as("a new A vertex does not take the held slot").isNotEqualTo(freed);

    // Batch 2 relabels another vertex B -> A: its replacement is created in A's bucket, where the freed slot is
    final Vertex[] other = new Vertex[1];
    database.transaction(() -> other[0] = database.newVertex("B").set("name", "other").save());
    final Vertex[] secondReplacement = new Vertex[1];
    database.transaction(() -> secondReplacement[0] = replacements.replace(other[0], "A"));

    assertThat(secondReplacement[0].getIdentity()).isNotEqualTo(freed);
    assertThat(replacements.resolve(original[0])).isSameAs(firstReplacement[0]);
    assertThat(replacements.resolve(other[0])).isSameAs(secondReplacement[0]);
    assertThat(replacements.resolve(secondReplacement[0])).isSameAs(secondReplacement[0]);
    assertThat(database.countType("A", false)).isEqualTo(1);
    assertThat(database.countType("B", false)).isEqualTo(1);

    // Once the statement is over the slot is the engine's again: the hold was all that kept it
    replacements.releaseHeldPositions();
    database.begin();
    final RID afterRelease = database.newVertex("A").save().getIdentity();
    database.rollback();
    assertThat(afterRelease).as("a new A vertex takes the released slot").isEqualTo(freed);
  }

  /**
   * The edge side of {@link #aReplacementNeverTakesTheSlotOfARecordReplacedEarlierInTheStatement}: an edge re-attached
   * once per relabelled endpoint, across committed batches, never lands on the slot a replaced edge freed, so an edge
   * bound before the first batch still resolves - and terminates - on the live copy incident to both live endpoints.
   */
  @Test
  // A hang detector: a RID naming two edges let resolveEdge() follow a cycle forever
  @Timeout(60)
  void aReattachedEdgeNeverTakesTheSlotOfAnEdgeReplacedEarlierInTheStatement() {
    final LabelReplacements replacements = new LabelReplacements();
    final Vertex[] source = new Vertex[1];
    final Vertex[] target = new Vertex[1];
    final Edge[] bound = new Edge[1];
    database.transaction(() -> {
      source[0] = database.newVertex("A").set("name", "s").save();
      target[0] = database.newVertex("B").set("name", "t").save();
      bound[0] = ((MutableVertex) source[0]).newEdge("E", target[0], "w", 7);
    });
    final RID freed = bound[0].getIdentity();

    // Batch 1 relabels the source and commits: the bound edge is re-created and its slot in E's bucket is free
    final Vertex[] newSource = new Vertex[1];
    database.transaction(() -> newSource[0] = replacements.replace(source[0], "C"));
    final Edge firstCopy = replacements.resolveEdge(bound[0]);
    assertThat(firstCopy.getIdentity()).isNotEqualTo(freed);

    // The freed edge slot is held while the map can answer for it: no new E edge takes it
    database.begin();
    final RID probe = database.newVertex("A").save().newEdge("E", database.newVertex("B").save()).getIdentity();
    database.rollback();
    assertThat(probe).as("a new E edge does not take the held slot").isNotEqualTo(freed);

    // Batch 2 relabels the target: the copy is re-attached again, in E's bucket, where the freed slot is
    final Vertex[] newTarget = new Vertex[1];
    database.transaction(() -> newTarget[0] = replacements.replace(target[0], "C"));

    final Edge live = replacements.resolveEdge(bound[0]);
    assertThat(live.getIdentity()).isNotEqualTo(freed);
    assertThat(replacements.resolveEdge(firstCopy)).isSameAs(live);
    assertThat(replacements.resolveEdge(live)).isSameAs(live);
    assertThat(live.getOut()).isEqualTo(newSource[0].getIdentity());
    assertThat(live.getIn()).isEqualTo(newTarget[0].getIdentity());
    assertThat(live.<Integer>get("w")).isEqualTo(7);
    assertThat(database.countType("E", false)).isEqualTo(1);

    replacements.releaseHeldPositions();
    database.begin();
    final RID afterRelease = database.newVertex("A").save().newEdge("E", database.newVertex("B").save()).getIdentity();
    database.rollback();
    assertThat(afterRelease).as("a new E edge takes the released slot").isEqualTo(freed);
  }

  /**
   * Issue #12336: an ordinary insert after a committed batch - a CREATE of the same statement, or a concurrent transaction -
   * used to take the slot of a record the statement replaced. The new record then had the replaced record's RID, and a binding
   * of it was redirected to the replacement. The slot is held instead, so the new record has a RID of its own and resolves to
   * itself, while the old binding still resolves to the replacement.
   */
  @Test
  void aPlainInsertNeverTakesTheSlotOfAReplacedRecordWhileTheStatementRuns() {
    final LabelReplacements replacements = new LabelReplacements();
    final Vertex[] original = new Vertex[1];
    database.transaction(() -> original[0] = database.newVertex("A").set("name", "old").save());
    final RID freed = original[0].getIdentity();

    final Vertex[] replacement = new Vertex[1];
    database.transaction(() -> replacement[0] = replacements.replace(original[0], "B"));

    final Vertex[] fresh = new Vertex[1];
    database.transaction(() -> fresh[0] = database.newVertex("A").set("fresh", true).save());

    assertThat(fresh[0].getIdentity()).isNotEqualTo(freed);
    final Vertex readBack = database.lookupByRID(fresh[0].getIdentity(), true).asVertex();
    assertThat(replacements.resolve(readBack)).isSameAs(readBack);
    assertThat(replacements.resolve(original[0])).isSameAs(replacement[0]);
    assertThat(isHeld(freed)).isTrue();

    replacements.releaseHeldPositions();
    assertThat(isHeld(freed)).isFalse();
  }

  /**
   * Two running statements can both hold one position (both relabel the same vertex before either commits): the one that
   * ends first must not free the slot the other still answers for.
   */
  @Test
  void aPositionStaysHeldUntilEveryHolderReleasedIt() {
    final Vertex[] vertex = new Vertex[1];
    database.transaction(() -> vertex[0] = database.newVertex("A").save());
    final RID rid = vertex[0].getIdentity();
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());

    bucket.holdPosition(rid.getPosition());
    bucket.holdPosition(rid.getPosition());
    bucket.releaseHeldPosition(rid.getPosition());
    assertThat(isHeld(rid)).isTrue();
    bucket.releaseHeldPosition(rid.getPosition());
    assertThat(isHeld(rid)).isFalse();
    // a release with no hold left is a no-op, never a negative count
    bucket.releaseHeldPosition(rid.getPosition());
    bucket.holdPosition(rid.getPosition());
    assertThat(isHeld(rid)).isTrue();
    bucket.releaseHeldPosition(rid.getPosition());
    assertThat(isHeld(rid)).isFalse();
  }

  /** Ending a map twice gives each hold back once: the second call must not release a hold another statement took. */
  @Test
  void releasingTwiceDoesNotReleaseAnotherHoldersPosition() {
    final LabelReplacements replacements = new LabelReplacements();
    final Vertex[] original = new Vertex[1];
    database.transaction(() -> original[0] = database.newVertex("A").save());
    final RID rid = original[0].getIdentity();
    database.transaction(() -> replacements.replace(original[0], "B"));

    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
    bucket.holdPosition(rid.getPosition()); // another statement's hold
    replacements.releaseHeldPositions();
    replacements.releaseHeldPositions();
    assertThat(isHeld(rid)).isTrue();
    bucket.releaseHeldPosition(rid.getPosition());
    assertThat(isHeld(rid)).isFalse();
  }

  /**
   * A page whose every record was replaced, its whole record table included, takes records again once the statement released
   * its holds: holding a slot never leaves the page in a state the allocator stops offering.
   */
  @Test
  void aPageEmptiedWhileItsSlotsAreHeldIsReusedOnceTheHoldsAreReleased() {
    database.getSchema().buildDocumentType().withName("Small").withTotalBuckets(1).create();
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType("Small").getBuckets(false).getFirst();
    final int maxRecordsInPage = bucket.getMaxRecordsInPage();
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < maxRecordsInPage; i++)
        rids.add(database.newDocument("Small").save().getIdentity());
    });
    final RID first = rids.getFirst();
    assertThat(rids.getLast().getPosition()).as("the record table of page 0 is full").isEqualTo(first.getPosition() + maxRecordsInPage - 1);

    // What a statement relabelling every record of the page does to it: every slot held, every record deleted and committed
    for (final RID rid : rids)
      bucket.holdPosition(rid.getPosition());
    database.transaction(() -> {
      for (final RID rid : rids)
        database.deleteRecord(rid.asDocument());
    });

    final RID[] whileHeld = new RID[1];
    database.begin();
    whileHeld[0] = database.newDocument("Small").save().getIdentity();
    database.rollback();
    assertThat(whileHeld[0].getPosition()).as("no held slot of page 0 is handed out").isGreaterThanOrEqualTo(maxRecordsInPage);

    for (final RID rid : rids)
      bucket.releaseHeldPosition(rid.getPosition());
    final RID[] afterRelease = new RID[1];
    database.begin();
    afterRelease[0] = database.newDocument("Small").save().getIdentity();
    database.rollback();
    assertThat(afterRelease[0]).as("the emptied page takes records again").isEqualTo(first);
  }

  /** A rolled-back attempt deleted nothing in the end, so the positions it held go back with the entries it recorded. */
  @Test
  void restoringASnapshotReleasesThePositionsTheDiscardedEntriesHeld() {
    final LabelReplacements replacements = new LabelReplacements();
    final Vertex[] original = new Vertex[1];
    database.transaction(() -> original[0] = database.newVertex("A").save());
    final RID rid = original[0].getIdentity();

    final LabelReplacements.Snapshot before = replacements.copy();
    database.begin();
    replacements.replace(original[0], "B");
    database.rollback();
    assertThat(isHeld(rid)).isTrue();

    replacements.restore(before);
    assertThat(isHeld(rid)).isFalse();
    assertThat(replacements.isEmpty()).isTrue();
  }

  /**
   * Every replacement is charged to the heap budget of the queries, by what it leaves in heap until the statement ends, and the
   * end of the statement gives the charge back (issue #15421).
   */
  @Test
  void aReplacementIsChargedToTheHeapBudgetUntilTheStatementEnds() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final LabelReplacements replacements = LabelReplacements.of(context);
    try {
      database.transaction(() -> {
        final MutableVertex bare = database.newVertex("A").save();
        replacements.replace(bare, "B");
        final long forABareVertex = replacements.chargedHeapBytes();
        assertThat(forABareVertex).isEqualTo(LabelReplacements.REPLACED_VERTEX_BYTES);

        // The properties of the vertex, its edges and their properties are held too
        final MutableVertex rich = database.newVertex("A").set("name", "n".repeat(1_000)).save();
        final MutableVertex other = database.newVertex("A").save();
        other.newEdge("E", rich, "w", "w".repeat(2_000));
        rich.newEdge("Light", other);
        Vertex current = replacements.replace(rich, "B");
        final long forARichVertex = replacements.chargedHeapBytes() - forABareVertex;
        assertThat(forARichVertex).isGreaterThan(
            LabelReplacements.REPLACED_VERTEX_BYTES + 2L * LabelReplacements.REPLACED_EDGE_BYTES + 3_000);

        // The same node again: one more replacement held, charged the same
        current = replacements.replace(current, "C");
        assertThat(replacements.chargedHeapBytes()).isEqualTo(forABareVertex + 2 * forARichVertex);
        assertThat(context.getQueryHeapTracker().getUsedBytes()).isLessThanOrEqualTo(replacements.chargedHeapBytes());

        // A nested plan borrows the map: only the statement's own context ends it
        final BasicCommandContext nested = new BasicCommandContext();
        nested.setDatabase(database);
        LabelReplacements.inherit(nested, context);
        LabelReplacements.endOfStatement(nested);
        assertThat(replacements.chargedHeapBytes()).isGreaterThan(0L);

        LabelReplacements.endOfStatement(context);
        assertThat(replacements.chargedHeapBytes()).isZero();
        assertThat(context.getQueryHeapTracker().getUsedBytes()).isZero();

        // Nothing would give back a charge made after the end of the statement: none is made
        replacements.replace(current, "A");
        assertThat(replacements.chargedHeapBytes()).isZero();
      });
    } finally {
      replacements.releaseHeldPositions();
    }
  }

  /** A statement that is refused heap by the budget is refused before the replacement writes anything (issue #15421). */
  @Test
  void aReplacementRefusedByTheHeapBudgetWritesNothing() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final LabelReplacements replacements = LabelReplacements.of(context);
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
    // The transaction begins with the budget disabled, so it is not counted: only the replacement is refused
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);
    try {
      database.transaction(() -> {
        final MutableVertex vertex = database.newVertex("A").set("name", "n".repeat(2 * 1024 * 1024)).save();
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
        final RID rid = vertex.getIdentity();

        assertThatThrownBy(() -> replacements.replace(vertex, "B")).isInstanceOf(HeapLimitExceededException.class)
            .hasMessageContaining(LabelReplacements.HEAP_OPERATION)
            .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());

        assertThat(replacements.isEmpty()).isTrue();
        assertThat(replacements.chargedHeapBytes()).isZero();
        assertThat(isHeld(rid)).isFalse();
        assertThat(rid.asVertex(true).getTypeName()).isEqualTo("A");
        assertThat(database.countType("B", false)).isZero();
      });
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
      replacements.releaseHeldPositions();
    }
  }

  /** The replacements of a rolled-back attempt hold no heap: restoring the snapshot gives back what they were charged (issue #15421). */
  @Test
  void restoringASnapshotGivesBackTheHeapTheDiscardedEntriesWereCharged() {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final LabelReplacements replacements = LabelReplacements.of(context);
    final Vertex[] vertices = new Vertex[2];
    database.transaction(() -> {
      vertices[0] = database.newVertex("A").save();
      vertices[1] = database.newVertex("A").set("name", "second").save();
    });
    try {
      database.begin();
      replacements.replace(vertices[0], "B");
      final long kept = replacements.chargedHeapBytes();
      final LabelReplacements.Snapshot before = replacements.copy();
      replacements.replace(vertices[1], "B");
      assertThat(replacements.chargedHeapBytes()).isGreaterThan(kept);

      replacements.restore(before);
      assertThat(replacements.chargedHeapBytes()).isEqualTo(kept);
      replacements.release(before);
      database.rollback();
    } finally {
      replacements.releaseHeldPositions();
    }
    assertThat(replacements.chargedHeapBytes()).isZero();
  }

  /**
   * Reading a binding points its entry straight at the live record, so the rows that all name a node as it was matched do not
   * walk a chain one replacement longer each (issue #15421). The shortcut is undone with the replacement it leads to.
   */
  @Test
  void aChainShortenedByAReadIsUndoneWithItsSnapshot() {
    database.transaction(() -> {
      final LabelReplacements replacements = new LabelReplacements();
      final MutableVertex original = database.newVertex("A").set("name", "n").save();
      final MutableVertex other = database.newVertex("A").save();
      final Edge edge = other.newEdge("E", original, "w", 1);
      final Vertex once = replacements.replace(original, "B");
      final Edge edgeOnce = replacements.resolveEdge(edge);

      final LabelReplacements.Snapshot snapshot = replacements.copy();
      final Vertex twice = replacements.replace(once, "C");
      final Vertex thrice = replacements.replace(twice, "A");
      // Read twice: through the chain, then through the shortened entry
      assertThat(replacements.resolve(original)).isSameAs(thrice);
      assertThat(replacements.resolve(original)).isSameAs(thrice);
      assertThat(replacements.resolve(once)).isSameAs(thrice);
      final Edge edgeThrice = replacements.resolveEdge(edge);
      assertThat(edgeThrice.getIn()).isEqualTo(thrice.getIdentity());
      assertThat(replacements.resolveEdge(edge)).isSameAs(edgeThrice);
      assertThat(replacements.resolveEdge(edgeOnce)).isSameAs(edgeThrice);

      replacements.restore(snapshot);
      replacements.release(snapshot);
      assertThat(replacements.resolve(original)).isSameAs(once);
      assertThat(replacements.resolve(once)).isSameAs(once);
      assertThat(replacements.resolveEdge(edge)).isSameAs(edgeOnce);
      replacements.releaseHeldPositions();
    });
  }

  /** A private map belongs to no statement, so it has no query to charge. */
  @Test
  void aPrivateMapChargesNothing() {
    final LabelReplacements replacements = new LabelReplacements();
    database.transaction(() -> {
      replacements.replace(database.newVertex("A").save(), "B");
      assertThat(replacements.chargedHeapBytes()).isZero();
    });
    replacements.releaseHeldPositions();
  }
}
