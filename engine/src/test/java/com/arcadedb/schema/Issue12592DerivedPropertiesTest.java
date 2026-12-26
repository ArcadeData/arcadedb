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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.utility.RWLockContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12592: the properties a module computes from the others ({@link DerivedProperties}) are written by every write of a record, and
 * the module is asked which types have them again when the types or their indexes change, not per record.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue12592DerivedPropertiesTest extends TestHelper {
  private final AtomicInteger asked = new AtomicInteger();

  /** The types with a unique index on "upper" hold the upper case of "name" there. */
  private void installProvider() {
    database.getSchema().getEmbedded().setDerivedPropertiesProvider(type -> {
      asked.incrementAndGet();
      for (final TypeIndex index : type.getAllIndexes(true))
        if (index.isUniqueIfPresent() && index.getPropertyNames().contains("upper"))
          return Issue12592DerivedPropertiesTest::upper;
      return null;
    });
  }

  private static void upper(final MutableDocument record) {
    if ("refused".equals(record.getString("name")))
      throw new IllegalArgumentException("refused");
    record.set("upper", record.getString("name").toUpperCase());
  }

  @Test
  void everyWriteOfATypeWithTheIndexSetsThem() throws Exception {
    installProvider();
    final DocumentType type = database.getSchema().createDocumentType("Doc");
    type.createProperty("upper", Type.STRING);
    final RID before = create("before");
    assertThat(read(before).has("upper")).isFalse();

    // the index changes the answer for a type already written to
    database.command("sql", "CREATE INDEX ON Doc (upper) UNIQUE");
    final RID rid = create("one");
    assertThat(read(rid).getString("upper")).isEqualTo("ONE");
    final int askedOnce = asked.get();
    create("two");
    database.transaction(() -> database.command("sql", "UPDATE Doc SET name = 'three' WHERE name = 'one'"));
    assertThat(read(rid).getString("upper")).isEqualTo("THREE");
    assertThat(asked.get()).as("not asked per record").isEqualTo(askedOnce);
    assertThat(database.query("sql", "SELECT FROM Doc WHERE upper = 'THREE'").stream()).hasSize(1);
    assertThat(database.query("sql", "SELECT FROM Doc WHERE upper = 'ONE'").stream()).isEmpty();

    // an exception refuses the write and leaves nothing
    assertThatThrownBy(() -> create("refused")).hasStackTraceContaining("refused");
    assertThat(database.countType("Doc", false)).isEqualTo(3L);

    // a restored record is a created one
    database.transaction(() -> database.deleteRecord(read(rid)));
    database.transaction(() -> database.command("sql", "RESTORE DOCUMENT Doc RID " + rid + " SET name = 'restored'"));
    assertThat(read(rid).getString("upper")).isEqualTo("RESTORED");

    // the types of a reloaded schema are new instances
    database.getSchema().getEmbedded().load(ComponentFile.MODE.READ_WRITE, true);
    assertThat(read(create("reloaded")).getString("upper")).isEqualTo("RELOADED");

    // a sub type is covered by the index it inherits, until the index is dropped
    database.command("sql", "CREATE DOCUMENT TYPE Sub EXTENDS Doc");
    final RID[] sub = new RID[1];
    database.transaction(() -> sub[0] = database.newDocument("Sub").set("name", "sub").save().getIdentity());
    assertThat(read(sub[0]).getString("upper")).isEqualTo("SUB");
    database.command("sql", "DROP INDEX `Doc[upper]`");
    assertThat(read(create("dropped")).has("upper")).isFalse();
  }

  @Test
  void whatIsAssignedAfterTheSaveCountsToo() {
    installProvider();
    database.getSchema().createDocumentType("Doc").createProperty("upper", Type.STRING);
    database.command("sql", "CREATE INDEX ON Doc (upper) UNIQUE");
    final RID rid = create("one");
    create("taken");

    database.transaction(() -> {
      final MutableDocument record = rid.asDocument().modify();
      record.set("name", "two").save();
      record.set("name", "three");
    });
    assertThat(read(rid).getString("upper")).isEqualTo("THREE");
    assertThat(database.query("sql", "SELECT FROM Doc WHERE upper = 'THREE'").stream()).hasSize(1);
    assertThat(database.query("sql", "SELECT FROM Doc WHERE upper = 'TWO'").stream()).isEmpty();

    assertThatThrownBy(() -> database.transaction(() -> {
      final MutableDocument record = rid.asDocument().modify();
      record.set("name", "four").save();
      record.set("name", "taken");
    })).isInstanceOf(DuplicatedKeyException.class);
  }

  /** The edge writes the vertex without its events: what was assigned to it before counts all the same. */
  @Test
  void whatIsAssignedToAVertexBeforeItsFirstEdgeCountsToo() {
    installProvider();
    database.getSchema().createVertexType("Doc").createProperty("upper", Type.STRING);
    database.getSchema().createEdgeType("Linked");
    database.command("sql", "CREATE INDEX ON Doc (upper) UNIQUE");
    final RID[] rids = new RID[2];
    for (int i = 0; i < rids.length; i++) {
      final int item = i;
      database.transaction(() -> {
        final MutableVertex target = database.newVertex("Doc").set("name", "target" + item).save();
        final MutableVertex vertex = database.newVertex("Doc").set("name", "first" + item).save();
        rids[item] = vertex.getIdentity();
        if (item == 1)
          // updated in the transaction too, not only created
          vertex.set("name", "second" + item).save();
        vertex.set("name", "last" + item);
        vertex.newEdge("Linked", target);
      });
      assertThat(read(rids[i]).getString("upper")).isEqualTo("LAST" + i);
      assertThat(database.query("sql", "SELECT FROM Doc WHERE upper = 'LAST" + i + "'").stream()).hasSize(1);
    }
    assertThat(database.query("sql", "SELECT FROM Doc WHERE upper LIKE 'FIRST%' OR upper LIKE 'SECOND%'").stream()).isEmpty();
  }

  /** The properties are computed with the indexes the write then feeds: no index can be registered in between. */
  @Test
  @Timeout(60)
  void anIndexIsNotRegisteredWhileARecordIsUpdated() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("Doc");
    final RID rid = create("one");
    final ExecutorService other = Executors.newSingleThreadExecutor();
    final AtomicInteger changedMeanwhile = new AtomicInteger();
    final AtomicReference<Future<?>> submitted = new AtomicReference<>();
    final AtomicInteger applied = new AtomicInteger();
    try {
      database.getSchema().getEmbedded().setDerivedPropertiesProvider(of -> of != type ? null : record -> {
        if (applied.getAndIncrement() > 0)
          return;
        final AtomicReference<Thread> changing = new AtomicReference<>();
        final Future<?> change = other.submit(() -> {
          changing.set(Thread.currentThread());
          type.createProperty("added", Type.STRING);
        });
        submitted.set(change);
        // the change ends, or waits for the update to
        while (!change.isDone() && !isWaitingForTheDatabase(changing.get()))
          Thread.onSpinWait();
        if (change.isDone())
          changedMeanwhile.incrementAndGet();
      });
      database.transaction(() -> rid.asDocument().modify().set("name", "two").save());
      // it goes on once the update has ended
      assertThat(submitted.get()).isNotNull();
      submitted.get().get();
    } finally {
      other.shutdown();
    }
    assertThat(type.existsProperty("added")).isTrue();
    assertThat(changedMeanwhile.get()).isZero();
  }

  /** The records a transaction saved before the index existed have not the properties: it is refused, and the retry writes them. */
  @Test
  void aTransactionOpenWhileTheIndexIsBuiltIsRetried() {
    installProvider();
    database.getSchema().createDocumentType("Doc").createProperty("upper", Type.STRING);
    final AtomicInteger attempts = new AtomicInteger();
    final RID[] rid = new RID[1];

    final ExecutorService other = Executors.newSingleThreadExecutor();
    try {
      database.transaction(() -> {
        rid[0] = database.newDocument("Doc").set("name", "open").save().getIdentity();
        if (attempts.getAndIncrement() == 0)
          CompletableFuture.runAsync(() -> database.command("sql", "CREATE INDEX ON Doc (upper) UNIQUE"), other).join();
      });
    } finally {
      other.shutdown();
    }

    assertThat(attempts.get()).isEqualTo(2);
    assertThat(read(rid[0]).getString("upper")).isEqualTo("OPEN");
    assertThat(database.countType("Doc", false)).isEqualTo(1L);
    assertThatThrownBy(() -> create("open")).isInstanceOf(DuplicatedKeyException.class);
  }

  @Test
  void aBulkLoadedEdgeAListenerRefusesIsReportedAsThat() {
    installProvider();
    database.getSchema().createVertexType("Node");
    database.getSchema().buildEdgeType().withName("Link").withTotalBuckets(1).create().createProperty("upper", Type.STRING);
    database.command("sql", "CREATE INDEX ON Link (upper) UNIQUE");
    final RID[] nodes = new RID[2];
    database.transaction(() -> {
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("Node").save().getIdentity();
    });
    database.getSchema().getType("Link").getEvents().registerListener((BeforeRecordCreateListener) record -> false);

    assertThatThrownBy(() -> {
      try (final GraphBatch batch = GraphBatch.builder(database).build()) {
        batch.newEdge(nodes[0], "Link", nodes[1], "name", "a");
      }
    }).hasStackTraceContaining("refused by a before-create listener");
  }

  /** Parked on the lock of the database: a thread that only waits for a moment inside the change is not. */
  private static boolean isWaitingForTheDatabase(final Thread thread) {
    if (thread == null || thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING)
      return false;
    for (final StackTraceElement frame : thread.getStackTrace())
      if (frame.getClassName().equals(RWLockContext.class.getName()) && "writeLock".equals(frame.getMethodName()))
        return true;
    return false;
  }

  private RID create(final String name) {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("name", name).save().getIdentity());
    return rid[0];
  }

  private static Document read(final RID rid) {
    return rid.asDocument(true);
  }
}
