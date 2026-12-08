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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #14340: {@code ALTER TYPE ... NAME} moves the files of the type outside the database write lock, and
 * a {@code DROP TYPE} of the same type that ran meanwhile took the write lock and dropped the type under it. The rename then
 * published the type object it had captured under the new name: a type with no bucket, and the edge buckets of the dropped type
 * left on disk.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TypeRenameDropRaceTest extends TestHelper {

  /**
   * The rename is held on the lock that reserves the new name of its first bucket, by a helper thread that owns the database write
   * lock, which makes it a rename in flight: it owns the per-type lock and has moved no file yet. A drop of the type that arrives
   * then must wait for it, not tear the type down under it. Without the wait the drop queues for the write lock behind the rename
   * and runs in the middle of the moves of the files.
   */
  @Test
  void aDropWaitsForTheRenameOfTheTypeInFlight() throws Exception {
    final LocalDocumentType type = (LocalDocumentType) createVertexTypeWithData("Src");
    final LocalDatabase embedded = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();

    final CountDownLatch lockHeld = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicReference<Throwable> holderFailure = new AtomicReference<>();
    final AtomicReference<Throwable> renameFailure = new AtomicReference<>();
    final AtomicReference<Throwable> dropFailure = new AtomicReference<>();

    final Thread holder = new Thread(() -> {
      try {
        embedded.executeInWriteLock(() -> {
          lockHeld.countDown();
          assertThat(release.await(60, TimeUnit.SECONDS)).isTrue();
          return null;
        });
      } catch (final Throwable t) {
        holderFailure.set(t);
      }
    }, "Issue14340-lock-holder");
    final Thread renamer = new Thread(() -> {
      try {
        type.rename("Dst");
      } catch (final Throwable t) {
        renameFailure.set(t);
      }
    }, "Issue14340-renamer");
    final Thread dropper = new Thread(() -> {
      try {
        database.getSchema().dropType("Src");
      } catch (final Throwable t) {
        dropFailure.set(t);
      }
    }, "Issue14340-dropper");

    holder.start();
    try {
      assertThat(lockHeld.await(30, TimeUnit.SECONDS)).as("the helper thread took the database write lock").isTrue();
      renamer.start();
      awaitParkedOnTheWriteLock(renamer);
      assertThat(type.renameLock.isLocked()).as("the rename in flight owns the lock of the type").isTrue();

      dropper.start();
      final boolean waitsForTheRename = awaitQueuedOn(type, dropper);
      assertThat(waitsForTheRename).as("the drop waits for the rename of the type, it does not start under it").isTrue();
    } finally {
      release.countDown();
      holder.join(60_000);
      renamer.join(60_000);
      dropper.join(60_000);
    }

    assertThat(holder.isAlive() || renamer.isAlive() || dropper.isAlive()).isFalse();
    assertThat(holderFailure.get()).isNull();
    assertThat(renameFailure.get()).as("the rename ran to its end").isNull();
    assertThat(dropFailure.get()).as("the type the drop named is gone under that name by then").isInstanceOf(SchemaException.class)
        .hasMessageContaining("Src");

    assertThat(database.getSchema().existsType("Src")).isFalse();
    assertThat(database.getSchema().existsType("Dst")).isTrue();
    assertThat(database.getSchema().getType("Dst").getBuckets(false)).hasSize(3);
    assertNoTypeWithoutBuckets();
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM Dst")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(10);
    }
  }

  /**
   * A drop inside a schema frame (a script of DDL, a bulk change) owns the database write lock, which the rename in flight needs to go
   * on: waiting for the rename would be waiting for each other. The drop is refused instead, and the rename ends as if it had not
   * been asked.
   */
  @Test
  void aDropInsideASchemaFrameIsRefusedWhileTheTypeIsBeingRenamed() throws Exception {
    final LocalDocumentType type = (LocalDocumentType) createVertexTypeWithData("Framed");
    final AtomicReference<Throwable> frameFailure = new AtomicReference<>();
    final AtomicReference<Throwable> renameFailure = new AtomicReference<>();
    final AtomicReference<Throwable> dropFailure = new AtomicReference<>();

    final Thread renamer = new Thread(() -> {
      try {
        type.rename("Framed2");
      } catch (final Throwable t) {
        renameFailure.set(t);
      }
    }, "Issue14340-renamer");
    final Thread framer = new Thread(() -> {
      try {
        database.getSchema().bulkChange(() -> {
          renamer.start();
          try {
            // the rename owns the lock of the type and waits for the write lock this frame holds
            awaitParkedOnTheWriteLock(renamer);
          } catch (final InterruptedException e) {
            throw new IllegalStateException(e);
          }
          assertThat(type.renameLock.isLocked()).as("the rename in flight owns the lock of the type").isTrue();
          try {
            database.getSchema().dropType("Framed");
          } catch (final SchemaException e) {
            dropFailure.set(e);
          }
        });
      } catch (final Throwable t) {
        frameFailure.set(t);
      }
    }, "Issue14340-framer");

    framer.start();
    framer.join(60_000);
    renamer.join(60_000);

    assertThat(framer.isAlive() || renamer.isAlive()).as("neither waits for the other").isFalse();
    assertThat(frameFailure.get()).isNull();
    assertThat(dropFailure.get()).isInstanceOf(SchemaException.class).hasMessageContaining("being renamed");
    assertThat(renameFailure.get()).as("the rename ran to its end").isNull();
    assertThat(database.getSchema().existsType("Framed")).isFalse();
    assertThat(database.getSchema().getType("Framed2").getBuckets(false)).hasSize(3);
    assertNoTypeWithoutBuckets();
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM Framed2")) {
      assertThat(rs.next().<Number>getProperty("c").intValue()).isEqualTo(10);
    }
  }

  /**
   * The name a drop waited for the type under can be given to another type by the time it gets the lock: the drop then goes for the
   * type that holds the name now, and waits for it if a rename of it is in flight, instead of dropping it under the lock of a type
   * that is gone.
   */
  @Test
  void aDropThatLostTheTypeItWaitedForWaitsForTheTypeThatHoldsTheNameNow() throws Exception {
    final LocalDocumentType first = (LocalDocumentType) createVertexTypeWithData("Held");
    final AtomicReference<Throwable> dropFailure = new AtomicReference<>();
    final Thread dropper = new Thread(() -> {
      try {
        database.getSchema().dropType("Held");
      } catch (final Throwable t) {
        dropFailure.set(t);
      }
    }, "Issue14340-dropper");

    LocalDocumentType second = null;
    first.renameLock.lock();
    try {
      dropper.start();
      assertThat(awaitQueuedOn(first, dropper)).as("the drop waits for the lock of the type it found").isTrue();

      // from the thread that owns the lock (it is reentrant): the type goes and another one takes its name, and a rename of that
      // one is in flight
      database.getSchema().dropType("Held");
      second = (LocalDocumentType) createVertexTypeWithData("Held");
      second.renameLock.lock();
    } finally {
      first.renameLock.unlock();
    }

    try {
      assertThat(awaitQueuedOn(second, dropper)).as("the drop waits for the type that holds the name now").isTrue();
      assertThat(database.getSchema().existsType("Held")).isTrue();
    } finally {
      second.renameLock.unlock();
      dropper.join(60_000);
    }

    assertThat(dropper.isAlive()).isFalse();
    assertThat(dropFailure.get()).isNull();
    assertThat(database.getSchema().existsType("Held")).isFalse();
    assertNoTypeWithoutBuckets();
  }

  /**
   * The other order: the drop ran first, and the rename that waited for it (or one that resolved the type before the drop) finds
   * no type. It used to move nothing, register the type object under the new name and leave a type that cannot hold a record.
   */
  @Test
  void aRenameOfADroppedTypeFindsNoType() {
    final DocumentType type = createVertexTypeWithData("Gone");
    database.getSchema().dropType("Gone");

    assertThatThrownBy(() -> type.rename("Gone2")).isInstanceOf(SchemaException.class).hasMessageContaining("Gone");

    assertThat(database.getSchema().existsType("Gone")).isFalse();
    assertThat(database.getSchema().existsType("Gone2")).as("the dropped type did not come back").isFalse();
    assertNoTypeWithoutBuckets();
  }

  /** The race of the issue, as its reporter drove it: the two statements started together, many times over. */
  @Test
  @Tag("slow")
  void concurrentRenameAndDropNeverLeaveATypeWithoutBuckets() throws Exception {
    final int iterations = 150;
    for (int i = 0; i < iterations; i++) {
      final String from = "R" + i;
      final String to = "S" + i;
      createVertexTypeWithData(from);

      final CyclicBarrier barrier = new CyclicBarrier(2);
      final List<Thread> threads = new ArrayList<>();
      threads.add(new Thread(() -> {
        try {
          barrier.await();
          database.command("sql", "ALTER TYPE " + from + " NAME " + to).close();
        } catch (final Exception e) {
          // refused: the type is gone
        }
      }, "Issue14340-rename-" + i));
      threads.add(new Thread(() -> {
        try {
          barrier.await();
          database.command("sql", "DROP TYPE " + from + " IF EXISTS UNSAFE").close();
        } catch (final Exception e) {
          // refused: the type was renamed
        }
      }, "Issue14340-drop-" + i));
      for (final Thread thread : threads)
        thread.start();
      for (final Thread thread : threads)
        thread.join(60_000);

      assertNoTypeWithoutBuckets();
      assertNoBucketFileOfNoBucket();
      for (final String name : new String[] { from, to })
        if (database.getSchema().existsType(name))
          database.getSchema().dropType(name);
    }
  }

  private DocumentType createVertexTypeWithData(final String name) {
    final VertexType type = database.getSchema().createVertexType(name, 3);
    type.createProperty("id", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "id");
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newVertex(name).set("id", i).save();
    });
    return type;
  }

  private void assertNoTypeWithoutBuckets() {
    for (final DocumentType type : database.getSchema().getTypes())
      assertThat(type.getBuckets(false)).as("buckets of type %s", type.getName()).isNotEmpty();
  }

  /** The edge buckets a dropped vertex type left on disk are bucket files that no type, nor the edge buckets of a vertex type, owns. */
  private void assertNoBucketFileOfNoBucket() {
    for (final ComponentFile file : ((DatabaseInternal) database).getFileManager().getFiles())
      if (file != null && "bucket".equals(file.getFileExtension()))
        assertThat(database.getSchema().getInvolvedTypeByBucketId(file.getFileId())).as("owner of the bucket file %s", file.getFileName())
            .isNotNull();
  }

  /** The renamer is waiting inside the write lock acquisition, so what it does before the first file moves is behind it. */
  private static void awaitParkedOnTheWriteLock(final Thread thread) throws InterruptedException {
    for (int i = 0; i < 3_000; i++) {
      final Thread.State state = thread.getState();
      if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING)
        for (final StackTraceElement frame : thread.getStackTrace())
          if (frame.getClassName().equals(LocalDatabase.class.getName()) && frame.getMethodName().equals("executeInWriteLock"))
            return;
      assertThat(thread.isAlive()).as("the renamer ended before it reached the write lock").isTrue();
      Thread.sleep(10);
    }
    throw new AssertionError("The renamer never parked on the database write lock");
  }

  /** Whether {@code thread} is queued on the rename lock of the type, waited for up to ten seconds. */
  private static boolean awaitQueuedOn(final LocalDocumentType type, final Thread thread) throws InterruptedException {
    for (int i = 0; i < 1_000; i++) {
      if (type.renameLock.hasQueuedThread(thread))
        return true;
      Thread.sleep(10);
    }
    return false;
  }
}
