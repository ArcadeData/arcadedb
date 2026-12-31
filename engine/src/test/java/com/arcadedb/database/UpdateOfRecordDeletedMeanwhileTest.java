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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database.TRANSACTION_ISOLATION_LEVEL;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A transaction reads a record, another one deletes it and commits, and the first one then saves its change of it. The page it works on
 * has a free slot where the record was, so a record that it inserts can take that slot, and the RID with it: the change of the deleted
 * record was then written over the new one, and both transactions committed.
 */
class UpdateOfRecordDeletedMeanwhileTest extends TestHelper {
  private RID record;

  @BeforeEach
  void oneBucket() {
    database.getSchema().buildDocumentType().withName("d").withTotalBuckets(1).create();
  }

  /** In place, and in parts over several pages. */
  @ParameterizedTest
  @CsvSource({ "10, READ_COMMITTED", "200_000, READ_COMMITTED", "10, REPEATABLE_READ", "200_000, REPEATABLE_READ" })
  void theInsertThatTakesTheSlotDoesNotHideTheConflict(final String length, final TRANSACTION_ISOLATION_LEVEL isolation) {
    twoRecords(Integer.parseInt(length.replace("_", "")));
    database.setTransactionIsolationLevel(isolation);
    assertThatThrownBy(() -> database.transaction(() -> {
      final Document read = database.lookupByRID(record, true).asDocument();
      inAnotherTransaction(() -> database.lookupByRID(record, true).delete());
      read.modify().set("name", "changed").save();
      insert("new", 10);
    }, false, 1)).isInstanceOf(ConcurrentModificationException.class);
    assertThat(names()).containsExactly("neighbour");
  }

  /** The record that has the slot by then is one of a third transaction, or a part of it. */
  @ParameterizedTest
  @ValueSource(ints = { 10, 200_000 })
  void aRecordOfAThirdTransactionInTheSlotIsNotChanged(final int length) {
    twoRecords(10);
    assertThatThrownBy(() -> database.transaction(() -> {
      final Document read = database.lookupByRID(record, true).asDocument();
      inAnotherTransaction(() -> database.lookupByRID(record, true).delete());
      inAnotherTransaction(() -> insert("third", length));
      read.modify().set("name", "changed").save();
      insert("new", 10);
    }, false, 1)).isInstanceOf(ConcurrentModificationException.class);
    assertThat(names()).containsExactlyInAnyOrder("neighbour", "third");
  }

  @Test
  void theDeleteOfADeletedRecordIsRefused() {
    twoRecords(10);
    assertThatThrownBy(() -> database.transaction(() -> {
      final Document read = database.lookupByRID(record, true).asDocument();
      inAnotherTransaction(() -> database.lookupByRID(record, true).delete());
      try {
        read.delete();
      } finally {
        insert("new", 10);
      }
    }, false, 1)).isInstanceOf(ConcurrentModificationException.class);
    assertThat(names()).containsExactly("neighbour");
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void anEdgeAndAVertexAsWell(final boolean vertex) {
    database.getSchema().buildVertexType().withName("v").withTotalBuckets(1).create();
    database.getSchema().buildEdgeType().withName("e").withTotalBuckets(1).create();
    final RID[] rids = new RID[3];
    database.transaction(() -> {
      final MutableVertex from = database.newVertex("v").set("name", "from").save();
      final MutableVertex to = database.newVertex("v").set("name", "to").save();
      rids[0] = from.getIdentity();
      rids[1] = to.getIdentity();
      rids[2] = vertex ? database.newVertex("v").set("name", "old").save().getIdentity() : from.newEdge("e", to, "name", "old").getIdentity();
    });
    assertThatThrownBy(() -> database.transaction(() -> {
      final Document read = database.lookupByRID(rids[2], true).asDocument();
      inAnotherTransaction(() -> database.lookupByRID(rids[2], true).delete());
      read.modify().set("name", "changed").save();
      if (vertex)
        database.newVertex("v").set("name", "new").save();
      else
        database.lookupByRID(rids[0], true).asVertex().newEdge("e", database.lookupByRID(rids[1], true).asVertex(), "name", "new");
    }, false, 1)).isInstanceOf(ConcurrentModificationException.class);
    database.transaction(() -> {
      // read, not counted: countType() answers from a cached counter
      assertThat(database.iterateType("v", false)).toIterable().hasSize(2);
      assertThat(database.iterateType("e", false)).toIterable().isEmpty();
      assertThat(database.lookupByRID(rids[0], true).asVertex().countEdges(Vertex.DIRECTION.OUT, "e")).isZero();
    });
  }

  @Test
  void theChangeIsRefusedWhenItIsSaved() {
    twoRecords(10);
    database.begin();
    final Document read = database.lookupByRID(record, true).asDocument();
    inAnotherTransaction(() -> database.lookupByRID(record, true).delete());
    assertThatThrownBy(() -> read.modify().set("name", "changed").save()).isInstanceOf(ConcurrentModificationException.class)
        .hasMessageContaining("deleted by a concurrent transaction");
    // the caller that goes on all the same writes nothing of the refused change
    final RID added = insert("new", 10);
    database.commit();
    assertThat(added).isEqualTo(record);
    assertThat(names()).containsExactlyInAnyOrder("neighbour", "new");
  }

  private void twoRecords(final int length) {
    database.transaction(() -> {
      record = insert("old", length);
      insert("neighbour", 10);
    });
  }

  private RID insert(final String name, final int length) {
    return database.newDocument("d").set("name", name).set("text", "x".repeat(length)).save().getIdentity();
  }

  private void inAnotherTransaction(final Runnable change) {
    final Throwable[] failure = new Throwable[1];
    final Thread other = new Thread(() -> {
      try {
        database.transaction(change::run);
      } catch (final Throwable e) {
        failure[0] = e;
      }
    });
    other.start();
    try {
      other.join();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
    assertThat(failure[0]).isNull();
  }

  private List<String> names() {
    final List<String> names = new ArrayList<>();
    database.transaction(() -> database.iterateType("d", false).forEachRemaining(one -> names.add(one.asDocument().getString("name"))));
    return names;
  }
}
