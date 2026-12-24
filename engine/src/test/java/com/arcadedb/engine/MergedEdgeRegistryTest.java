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
package com.arcadedb.engine;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The protocol of {@link MergedEdgeRegistry} (issue #11482), deterministically: what a key is, and how a commit is refused by
 * another one that committed after its begin or is committing now. The concurrent end-to-end behaviour is covered by
 * {@code CypherConcurrentWriteTest.Issue11482ConcurrentMergeRelationship}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class MergedEdgeRegistryTest {
  private static final RID A = new RID(3, 10);
  private static final RID B = new RID(3, 11);

  @Test
  void theKeyIsTheUnorderedPairTheTypeAndTheMatchedProperties() {
    final long key = MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1"));
    assertThat(MergedEdgeRegistry.keyOf(B, A, "R", Map.of("uuid", "e1"))).isEqualTo(key);
    assertThat(MergedEdgeRegistry.stripeOf(A, B, "R", Map.of("uuid", "e1"))).isBetween(0, MergedEdgeRegistry.STRIPES - 1);

    // Entry order does not matter, a whole number is the same key whatever its class
    final Map<String, Object> ordered = new LinkedHashMap<>();
    ordered.put("a", 1);
    ordered.put("b", "x");
    final Map<String, Object> reversed = new LinkedHashMap<>();
    reversed.put("b", "x");
    reversed.put("a", 1L);
    assertThat(MergedEdgeRegistry.keyOf(A, B, "R", ordered)).isEqualTo(MergedEdgeRegistry.keyOf(A, B, "R", reversed));
    assertThat(MergedEdgeRegistry.keyOf(A, B, "R", Map.of("n", 2.0))).isEqualTo(MergedEdgeRegistry.keyOf(A, B, "R", Map.of("n", 2)));

    // No properties and an empty map are the type-only key
    assertThat(MergedEdgeRegistry.keyOf(A, B, "R", null)).isEqualTo(MergedEdgeRegistry.keyOf(A, B, "R", Map.of()));
  }

  @Test
  void aStripeCommittedAfterTheBeginIsRefused() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long[] stripes = { MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1")) };

    final long firstBegin = registry.getSequence();
    final long secondBegin = registry.getSequence();

    assertThat(registry.reserve(stripes, 1, stripes, 1, firstBegin)).isTrue();
    registry.committed(stripes, 1);

    // Began before that commit: its read could not see the relationship
    assertThat(registry.reserve(stripes, 1, stripes, 1, secondBegin)).isFalse();
    // Began after it: its read saw the relationship, so a creation of the same key is not refused
    assertThat(registry.reserve(stripes, 1, stripes, 1, registry.getSequence())).isTrue();
    registry.release(stripes, 1);
  }

  @Test
  void aStripeBeingCommittedRefusesTheSecondCommitAndNotTheFirst() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long[] stripes = { MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1")) };
    final long begin = registry.getSequence();

    assertThat(registry.reserve(stripes, 1, stripes, 1, begin)).isTrue();
    assertThat(registry.reserve(stripes, 1, stripes, 1, begin)).isFalse();

    // The first one rolls back: the stripe is free again, and nothing was committed in it
    registry.release(stripes, 1);
    assertThat(registry.reserve(stripes, 1, stripes, 1, begin)).isTrue();
    registry.release(stripes, 1);
  }

  @Test
  void everyStripeIsFreeAgainOnceItsCommitEndsWhicheverWayItEnds() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long own = MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1"));
    final long typeOnly = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long[] marked = { own, typeOnly };

    assertThat(registry.reserve(new long[] { own }, 1, marked, 2, registry.getSequence())).isTrue();
    assertThat(registry.inFlight(own)).isEqualTo(1);
    registry.committed(marked, 2);
    assertThat(registry.inFlight(own)).isZero();
    assertThat(registry.inFlight(typeOnly)).isZero();

    assertThat(registry.reserve(new long[] { own }, 1, marked, 2, registry.getSequence())).isTrue();
    registry.release(marked, 2);
    // A second release of the same stripes cannot drive a counter below zero, which would leave the stripe refusing for good
    registry.release(marked, 2);
    assertThat(registry.inFlight(own)).isZero();
    assertThat(registry.reserve(new long[] { own }, 1, marked, 2, registry.getSequence())).isTrue();
  }

  @Test
  void twoRelationshipsOfOneTransactionSharingAStripeAreNotItsOwnConflict() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long typeOnly = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long[] checked = { MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1")),
        MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e2")) };
    // Both mark the type-only stripe of the pair
    final long[] marked = { checked[0], typeOnly, checked[1], typeOnly };

    assertThat(registry.reserve(checked, 2, marked, 4, registry.getSequence())).isTrue();
    registry.committed(marked, 4);
  }

  @Test
  void aMatchByTypeAloneIsRefusedByAConcurrentMatchByProperties() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long typeOnly = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long withProperties = MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1"));
    final long begin = registry.getSequence();

    // MERGE (a)-[:R {uuid: 'e1'}]->(b) commits: it checks its own stripe and marks the type-only one too
    assertThat(registry.reserve(new long[] { withProperties }, 1, new long[] { withProperties, typeOnly }, 2, begin)).isTrue();
    registry.committed(new long[] { withProperties, typeOnly }, 2);

    // MERGE (a)-[:R]->(b), begun before, would have matched it
    assertThat(registry.reserve(new long[] { typeOnly }, 1, new long[] { typeOnly }, 1, begin)).isFalse();
  }

  @Test
  void aMatchByAStrictSubsetOfAnotherMatchsPropertiesIsTheDocumentedLimit() {
    // {uuid: 'e1'} would have matched a relationship created by {uuid: 'e1', kind: 'a'}, but its key is a different stripe and the
    // larger map marks only its own and the type-only one: the registry does not see it (a unique constraint does)
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long larger = MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1", "kind", "a"));
    final long smaller = MergedEdgeRegistry.keyOf(A, B, "R", Map.of("uuid", "e1"));
    final long typeOnly = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long begin = registry.getSequence();

    registry.reserve(new long[] { larger }, 1, new long[] { larger, typeOnly }, 2, begin);
    registry.committed(new long[] { larger, typeOnly }, 2);

    if (smaller != larger && smaller != typeOnly)
      assertThat(registry.reserve(new long[] { smaller }, 1, new long[] { smaller, typeOnly }, 2, begin)).isTrue();
  }

  /** Issue #11782: a key committed after the begin refuses only a creation under the same key, not one sharing its stripe. */
  @Test
  void anotherKeyCommittedInTheSameStripeDoesNotRefuse() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long committed = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long sharingItsStripe = MergedEdgeRegistry.keyOf(A, ridSharingTheStripe(), "R", null);
    final long begin = registry.getSequence();

    assertThat(registry.reserve(new long[] { committed }, 1, new long[] { committed }, 1, begin)).isTrue();
    registry.committed(new long[] { committed }, 1);

    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, begin)).isTrue();
    registry.committed(new long[] { sharingItsStripe }, 1);
    assertThat(registry.reserve(new long[] { committed }, 1, new long[] { committed }, 1, begin)).isFalse();
  }

  /** Issue #11782: a commit in flight refuses only a creation under one of its own keys, not one sharing a stripe with them. */
  @Test
  void anotherKeyBeingCommittedInTheSameStripeDoesNotRefuse() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long inFlight = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long sharingItsStripe = MergedEdgeRegistry.keyOf(A, ridSharingTheStripe(), "R", null);
    final long begin = registry.getSequence();

    assertThat(registry.reserve(new long[] { inFlight }, 1, new long[] { inFlight }, 1, begin)).isTrue();
    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, begin)).isTrue();
    assertThat(registry.reserve(new long[] { inFlight }, 1, new long[] { inFlight }, 1, begin)).isFalse();

    registry.release(new long[] { inFlight }, 1);
    assertThat(registry.inFlight(inFlight)).isZero();
    assertThat(registry.inFlight(sharingItsStripe)).isEqualTo(1);
    registry.committed(new long[] { sharingItsStripe }, 1);
    assertThat(registry.inFlight(sharingItsStripe)).isZero();
  }

  /**
   * Issue #11782: the tables of committed keys are bounded: once the current one is full it replaces the previous one and a new one
   * starts. A transaction that began before the previous table started cannot tell a key from its stripe any more, and is refused by
   * a moved stripe as before; one that began after is not.
   */
  @Test
  void aTransactionOlderThanTheTablesOfCommittedKeysFallsBackToTheStripe() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long first = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long sharingItsStripe = MergedEdgeRegistry.keyOf(A, ridSharingTheStripe(), "R", null);
    final long beforeTheRestart = registry.getSequence();

    assertThat(registry.reserve(new long[] { first }, 1, new long[] { first }, 1, beforeTheRestart)).isTrue();
    registry.committed(new long[] { first }, 1);
    // Enough other keys to fill both tables, in commits of 1,000
    fill(registry, 0, 2 * (MergedEdgeRegistry.EXACT_KEYS / 1_000 + 1));
    final long afterTheRestart = registry.getSequence();
    registry.reserve(new long[] { first }, 1, new long[] { first }, 1, afterTheRestart);
    registry.committed(new long[] { first }, 1);

    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, beforeTheRestart)).isFalse();
    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, afterTheRestart)).isTrue();
  }

  /**
   * Issue #12643: a transaction that began before the current table started, but after the previous one did, still decides its keys
   * one by one: a bulk load of 500 relationships a commit marks about 3,000 keys, so one table starts over every ten commits, and a
   * transaction of 8 writers spans that many. Refused by any moved stripe, its commits were refused for relationships nobody created.
   */
  @Test
  void aTransactionOlderThanTheCurrentTableIsDecidedByTheKeysOfThePreviousOne() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long first = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long sharingItsStripe = MergedEdgeRegistry.keyOf(A, ridSharingTheStripe(), "R", null);
    final long beforeTheRestart = registry.getSequence();

    registry.reserve(new long[] { first }, 1, new long[] { first }, 1, beforeTheRestart);
    registry.committed(new long[] { first }, 1);
    // Enough other keys to fill one table: the one holding the first key becomes the previous one
    fill(registry, 0, MergedEdgeRegistry.EXACT_KEYS / 1_000 + 1);

    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, beforeTheRestart)).isTrue();
    registry.release(new long[] { sharingItsStripe }, 1);
    assertThat(registry.reserve(new long[] { first }, 1, new long[] { first }, 1, beforeTheRestart)).as("its own key moved").isFalse();
  }

  private static void fill(final MergedEdgeRegistry registry, final int fromCommit, final int commits) {
    final long[] filler = new long[1_000];
    for (int commit = fromCommit; commit < fromCommit + commits; commit++) {
      for (int i = 0; i < filler.length; i++)
        filler[i] = MergedEdgeRegistry.keyOf(new RID(7, (long) commit * filler.length + i), A, "S", null);
      assertThat(registry.reserve(filler, filler.length, filler, filler.length, registry.getSequence())).isTrue();
      registry.committed(filler, filler.length);
    }
  }

  @Test
  void aCommitWithMoreKeysThanTheTableHoldsIsNotKeptInIt() {
    final MergedEdgeRegistry registry = new MergedEdgeRegistry();
    final long first = MergedEdgeRegistry.keyOf(A, B, "R", null);
    final long sharingItsStripe = MergedEdgeRegistry.keyOf(A, ridSharingTheStripe(), "R", null);
    final long beforeTheBulk = registry.getSequence();

    // One bulk commit: the relationship of A and B, and more others than the table of committed keys holds
    final long[] bulk = new long[MergedEdgeRegistry.EXACT_KEYS + 1];
    bulk[0] = first;
    for (int i = 1; i < bulk.length; i++)
      bulk[i] = MergedEdgeRegistry.keyOf(new RID(7, i), A, "S", null);
    assertThat(registry.reserve(bulk, bulk.length, bulk, bulk.length, beforeTheBulk)).isTrue();
    registry.committed(bulk, bulk.length);
    final long afterTheBulk = registry.getSequence();

    assertThat(registry.exactKeys()).as("the table stays within its bound").isLessThanOrEqualTo(MergedEdgeRegistry.EXACT_KEYS);
    // A transaction that began before the bulk commit decides by the moved stripe, one that began after it is not refused
    assertThat(registry.reserve(new long[] { first }, 1, new long[] { first }, 1, beforeTheBulk)).isFalse();
    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, beforeTheBulk)).isFalse();
    assertThat(registry.reserve(new long[] { first }, 1, new long[] { first }, 1, afterTheBulk)).isTrue();
    registry.committed(new long[] { first }, 1);
    // And a key committed after the bulk is kept again: a transaction that began between the two is refused by that key alone
    assertThat(registry.exactKeys()).isEqualTo(1);
    assertThat(registry.reserve(new long[] { first }, 1, new long[] { first }, 1, afterTheBulk)).isFalse();
    assertThat(registry.reserve(new long[] { sharingItsStripe }, 1, new long[] { sharingItsStripe }, 1, afterTheBulk)).isTrue();
  }

  /** A vertex whose relationship of type R with {@link #A} has a key other than the one of A and {@link #B}, in the same stripe. */
  private static RID ridSharingTheStripe() {
    final int stripe = MergedEdgeRegistry.stripeOf(A, B, "R", null);
    for (long position = 0; ; position++) {
      final RID candidate = new RID(5, position);
      if (MergedEdgeRegistry.stripeOf(A, candidate, "R", null) == stripe)
        return candidate;
    }
  }

  /**
   * Issue #12483: the commit of a relationship of a type with an exact-key index marks the {@link MergedEdgeRegistry} key a MERGE
   * answered by that index checks, with the values the commit writes, whatever statement or API call created it.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class MergedEdgeRelationshipMarks extends TestHelper {
    private RID a;
    private RID b;

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("V", 1);
        database.getSchema().createEdgeType("E", 1).createProperty("uuid", Type.STRING);
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "E", "uuid");
        database.getSchema().createEdgeType("Plain", 1).createProperty("uuid", Type.STRING);
        a = database.newVertex("V").save().getIdentity();
        b = database.newVertex("V").save().getIdentity();
      });
    }

    // Regression: #12483
    /**
     * A relationship changed after its save and never saved again is committed with what the save wrote: that is the key marked, not
     * the one only the object holds.
     */
    @Test
    void aRelationshipChangedAfterItsSaveIsMarkedWithTheKeyTheCommitWrites() {
      final long since = registry().getSequence();
      database.transaction(() -> {
        final MutableEdge edge = ((Vertex) database.lookupByRID(a, true)).newEdge("E", b, "uuid", "x");
        edge.set("uuid", "other");
      });

      assertThat(database.query("sql", "SELECT uuid FROM E").next().<String>getProperty("uuid")).isEqualTo("x");
      assertThat(registry().isCommittedSince(keyOf("E", "x"), since)).isTrue();
      assertThat(registry().isCommittedSince(keyOf("E", "other"), since)).isFalse();
    }

    // Regression: #12483
    /** A list key changed in place after the save assigns nothing and is not written: the key marked is the one the save wrote. */
    @SuppressWarnings("unchecked")
    @Test
    void aListKeyChangedInPlaceAfterTheSaveIsMarkedWithTheValueTheCommitWrites() {
      database.transaction(() -> {
        database.getSchema().createEdgeType("L", 1).createProperty("tags", Type.LIST, "STRING");
        database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "L", "tags");
      });

      final long since = registry().getSequence();
      database.transaction(() -> {
        final MutableEdge edge = ((Vertex) database.lookupByRID(a, true)).newEdge("L", b, "tags", new ArrayList<>(List.of("a")));
        ((List<String>) edge.get("tags")).add("b");
      });

      assertThat(database.query("sql", "SELECT tags FROM L").next().<List<String>>getProperty("tags")).containsExactly("a");
      assertThat(registry().isCommittedSince(MergedEdgeRegistry.keyOf(a, b, "L", Map.of("tags", List.of("a"))), since)).isTrue();
      assertThat(registry().isCommittedSince(MergedEdgeRegistry.keyOf(a, b, "L", Map.of("tags", List.of("a", "b"))), since)).isFalse();

      // The index entry is taken from the object at the commit, so it holds the change the record does not: a disagreement of the index
      // with the record that this test does not cover, put right here so the integrity check of the teardown judges the rest
      database.command("sql", "CHECK DATABASE FIX").close();
    }

    // Regression: #12483
    /** The key a SET after the creation gives, saved, is the one the commit writes and marks. */
    @Test
    void aRelationshipGivenItsKeyAfterItsCreationAndSavedIsMarkedWithIt() {
      final long since = registry().getSequence();
      database.transaction(() -> {
        final MutableEdge edge = ((Vertex) database.lookupByRID(a, true)).newEdge("E", b);
        edge.set("uuid", "y").save();
      });

      assertThat(registry().isCommittedSince(keyOf("E", "y"), since)).isTrue();
    }

    // Regression: #12483
    /** A type with no exact-key index marks nothing: no MERGE answers its existence check from an index. */
    @Test
    void aRelationshipOfATypeWithoutAnIndexMarksNothing() {
      final long since = registry().getSequence();
      database.transaction(() -> ((Vertex) database.lookupByRID(a, true)).newEdge("Plain", b, "uuid", "z"));

      assertThat(registry().isCommittedSince(keyOf("Plain", "z"), since)).isFalse();
      assertThat(registry().getSequence()).isEqualTo(since);
    }

    private long keyOf(final String type, final String uuid) {
      return MergedEdgeRegistry.keyOf(a, b, type, Map.of("uuid", uuid));
    }

    private MergedEdgeRegistry registry() {
      return ((DatabaseInternal) database).getTransactionManager().getMergedEdges();
    }
  }
}
