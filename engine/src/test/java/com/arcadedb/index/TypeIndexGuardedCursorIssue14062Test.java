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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14062: the streaming readers of a {@link TypeIndex} ({@code range}, {@code iterator}) answer whatever sub-indexes the index
 * has while they run, so an openCypher range scan, an {@code ORDER BY ... LIMIT} or a {@code max()} served by them came back short, with
 * no error, when a concurrent DROP or CREATE INDEX changed the index under them. {@code rangeForQuery} and {@code iteratorForQuery} are
 * the guarded flavours, as {@link TypeIndex#getForQuery} is for a lookup: they refuse an index that is not ready before the read, and
 * raise the {@link StaleIndexException} every guarded reader plans again on as soon as the index is no longer the one they opened,
 * whatever the consumer has read by then.
 */
class TypeIndexGuardedCursorIssue14062Test extends TestHelper {
  private static final int    RECORDS     = 600;
  private static final int    BUCKETS     = 4;
  private static final long   HANG_DETECT = 60;
  private static final String TYPE        = "Doc";

  private final ExecutorService executor = Executors.newCachedThreadPool();

  @AfterEach
  void stopExecutor() {
    IndexBuildTestHooks.onRecordIndexed = null;
    executor.shutdownNow();
  }

  @Test
  void theGuardedReadersAnswerWhatTheRawOnesAnswer() {
    final TypeIndex index = createIndex();

    assertThat(drain(index.rangeForQuery(true, new Object[] { 10L }, true, new Object[] { 19L }, true))).isNotEmpty()
        .containsExactlyElementsOf(drain(index.range(true, new Object[] { 10L }, true, new Object[] { 19L }, true)));
    assertThat(drain(index.rangeForQuery(false, new Object[] { 19L }, false, new Object[] { 10L }, false))).hasSize(8 * 6)
        .containsExactlyElementsOf(drain(index.range(false, new Object[] { 19L }, false, new Object[] { 10L }, false)));
    assertThat(drain(index.iteratorForQuery(true))).hasSize(RECORDS).containsExactlyElementsOf(drain(index.iterator(true)));
    assertThat(drain(index.iteratorForQuery(false))).hasSize(RECORDS).containsExactlyElementsOf(drain(index.iterator(false)));
    assertThat(drain(index.iteratorForQuery(true, new Object[] { 90L }, true))).isNotEmpty()
        .containsExactlyElementsOf(drain(index.iterator(true, new Object[] { 90L }, true)));
  }

  @Test
  void aGuardedCursorKeepsTheKeysAndTheRecordOfTheEntryItReturned() {
    final TypeIndex index = createIndex();
    try (final IndexCursor raw = index.iterator(true); final IndexCursor guarded = index.iteratorForQuery(true)) {
      assertThat(guarded.getBinaryKeyTypes()).isEqualTo(raw.getBinaryKeyTypes());
      assertThat(guarded.hasNext()).isTrue();
      final Identifiable entry = guarded.next();
      assertThat(guarded.getRecord()).isEqualTo(entry);
      assertThat(guarded.getKeys()).containsExactly(0L);
    }
  }

  @Test
  void aReadOfAnIndexWithoutSubIndexesIsRefusedAtOpen() {
    final TypeIndex index = createIndex();

    // the state a concurrent drop leaves for a moment: the wrapper still valid, its sub-indexes gone
    final IndexInternal[] snapshot = index.getIndexesOnBuckets();
    for (final IndexInternal subIndex : snapshot)
      index.removeIndexOnBucket(subIndex);
    try {
      assertThatThrownBy(() -> index.rangeForQuery(true, new Object[] { 1L }, true, new Object[] { 9L }, true)).isInstanceOf(
          StaleIndexException.class);
      assertThatThrownBy(() -> index.iteratorForQuery(true)).isInstanceOf(StaleIndexException.class);
      assertThatThrownBy(() -> index.iteratorForQuery(false, new Object[] { 9L }, true)).isInstanceOf(StaleIndexException.class);
    } finally {
      for (final IndexInternal subIndex : snapshot)
        index.addIndexOnBucket(subIndex);
    }
    assertThat(drain(index.iteratorForQuery(true))).hasSize(RECORDS);
  }

  @Test
  void aReadOfADroppedIndexIsRefusedAtOpen() {
    final TypeIndex index = createIndex();
    database.getSchema().dropIndex(index.getName());

    assertThatThrownBy(() -> index.iteratorForQuery(true)).isInstanceOf(StaleIndexException.class);
    assertThatThrownBy(() -> index.rangeForQuery(true, new Object[] { 1L }, true, new Object[] { 9L }, true)).isInstanceOf(
        StaleIndexException.class);
  }

  /**
   * The cursor that spans the sub-indexes of an index has read the first entry of each one when it opens, so a drop that takes a
   * sub-index away afterwards leaves a cursor that goes on, minus the entries of that sub-index: the guard must say so on the very
   * next call, whether or not the consumer is going to stop early.
   */
  @Test
  void aCursorOpenedBeforeASubIndexWasTakenAwayRefusesToGoOn() {
    final TypeIndex index = createIndex();
    final IndexInternal[] snapshot = index.getIndexesOnBuckets();

    final IndexCursor cursor = index.iteratorForQuery(true);
    assertThat(cursor.hasNext()).isTrue();
    cursor.next();

    index.removeIndexOnBucket(snapshot[0]);
    try {
      assertThatThrownBy(cursor::hasNext).isInstanceOf(StaleIndexException.class);
      assertThatThrownBy(cursor::next).isInstanceOf(StaleIndexException.class);
    } finally {
      index.addIndexOnBucket(snapshot[0]);
      cursor.close();
    }
  }

  @Test
  void aCursorOpenedBeforeASubIndexWasAddedRefusesToGoOn() {
    final TypeIndex index = createIndex();
    final IndexInternal[] snapshot = index.getIndexesOnBuckets();

    final IndexCursor cursor = index.rangeForQuery(true, new Object[] { 10L }, true, new Object[] { 19L }, true);
    assertThat(cursor.hasNext()).isTrue();

    // a sub-index added and one removed: the same number of sub-indexes at the end, which only a counter tells from no change
    index.removeIndexOnBucket(snapshot[0]);
    index.addIndexOnBucket(snapshot[0]);
    try {
      assertThatThrownBy(() -> {
        while (cursor.hasNext())
          cursor.next();
      }).isInstanceOf(StaleIndexException.class);
    } finally {
      cursor.close();
    }
  }

  @Test
  void aCursorOpenedBeforeTheIndexWasDroppedRefusesToGoOnAndTheEndOfItIsNotTrusted() {
    final TypeIndex index = createIndex();

    final IndexCursor cursor = index.iteratorForQuery(false);
    assertThat(cursor.hasNext()).isTrue();
    cursor.next();

    database.getSchema().dropIndex(index.getName());
    assertThatThrownBy(() -> {
      // a cursor over files a drop deleted may answer "no more" or an error: neither is an answer
      while (cursor.hasNext())
        cursor.next();
    }).isInstanceOf(StaleIndexException.class);
    cursor.close();
  }

  @Test
  void aCursorThatIsDrainedBeforeAnyChangeAnswersEverything() {
    final TypeIndex index = createIndex();

    final List<Identifiable> entries = drain(index.iteratorForQuery(true));
    assertThat(entries).hasSize(RECORDS);

    // a change after the read does not touch what it answered
    database.getSchema().dropIndex(index.getName());
    assertThat(entries).hasSize(RECORDS);
  }

  /**
   * An index being created is registered before its sub-indexes are filled: it holds the entries of the buckets built so far only.
   * The raw readers answer from it; the guarded ones refuse until it is built.
   */
  @Test
  void aReadOfAnIndexBeingBuiltIsRefusedUntilItIsBuilt() throws Exception {
    final DocumentType type = createType();
    final CountDownLatch paused = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean pausedOnce = new AtomicBoolean();
    IndexBuildTestHooks.onRecordIndexed = (built, rid) -> {
      if (pausedOnce.compareAndSet(false, true)) {
        paused.countDown();
        try {
          if (!release.await(HANG_DETECT, TimeUnit.SECONDS))
            throw new IllegalStateException("The test never released the build");
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    };

    final Future<?> build = executor.submit(() -> database.command("sql", "CREATE INDEX ON " + TYPE + " (k) NOTUNIQUE").close());
    try {
      assertThat(paused.await(HANG_DETECT, TimeUnit.SECONDS)).as("the build reached its first record").isTrue();

      final TypeIndex building = type.getPolymorphicIndexByProperties("k");
      assertThat(building).as("the index is registered while it is built").isNotNull();
      assertThat(building.isReadyForQueries()).isFalse();
      assertThatThrownBy(() -> building.iteratorForQuery(true)).isInstanceOf(StaleIndexException.class);
      assertThatThrownBy(() -> building.rangeForQuery(true, new Object[] { 1L }, true, new Object[] { 9L }, true)).isInstanceOf(
          StaleIndexException.class);
    } finally {
      release.countDown();
    }
    build.get(HANG_DETECT, TimeUnit.SECONDS);
    IndexBuildTestHooks.onRecordIndexed = null;

    final TypeIndex built = type.getPolymorphicIndexByProperties("k");
    assertThat(built.isReadyForQueries()).isTrue();
    assertThat(drain(built.iteratorForQuery(true))).hasSize(RECORDS);
  }

  private TypeIndex createIndex() {
    final DocumentType type = createType();
    return type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "k");
  }

  private DocumentType createType() {
    final DocumentType type = database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(BUCKETS).create();
    type.createProperty("k", Type.LONG);
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(TYPE).set("k", (long) (i % 100)).save();
    });
    return type;
  }

  private static List<Identifiable> drain(final IndexCursor cursor) {
    final List<Identifiable> entries = new ArrayList<>();
    try (cursor) {
      while (cursor.hasNext())
        entries.add(cursor.next().getIdentity());
    }
    return entries;
  }
}
