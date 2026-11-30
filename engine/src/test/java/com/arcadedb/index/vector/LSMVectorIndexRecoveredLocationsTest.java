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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeLSMVectorIndexBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The location index the first open after a crash materializes must agree with the pages WAL recovery restored (issue #13216).
 * A direct {@code build()} of an index that already holds its vectors supersedes every vector (one tombstone and one fresh
 * entry each); with the page flush suspended and the database killed right after, recovery replays the built pages as full
 * images. The first open used to count some of the superseded ids as live, until a second open read the pages again: the
 * replay applied the pages to the locations in the order the WAL entry lists them (hash order), and a page holding the live
 * entry of an id applied after the page holding its tombstone brought it back. Which ids came back depended on the page hash,
 * so the end-to-end tests are kept as the scenario of the report, and the page-order tests drive the newest-first order
 * deterministically.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class LSMVectorIndexRecoveredLocationsTest {
  private static final int    DIMENSIONS = 32;
  private static final int    RECORDS    = 300;
  private static final String TYPE_NAME  = "G";
  private static final String INDEX_NAME = TYPE_NAME + "[vector]";
  private static final String DB_PATH    = "target/databases/LSMVectorIndexRecoveredLocationsTest";

  private DatabaseFactory factory;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    final Database created = factory.create();
    final Random rnd = new Random(31);
    created.getSchema().buildDocumentType().withName(TYPE_NAME).withTotalBuckets(1).create()
        .createProperty("vector", Type.ARRAY_OF_FLOATS);
    created.transaction(() -> {
      for (int i = 0; i < RECORDS; i++) {
        final float[] v = new float[DIMENSIONS];
        for (int d = 0; d < DIMENSIONS; d++)
          v[d] = (float) rnd.nextGaussian();
        created.newDocument(TYPE_NAME).set("vector", v).save();
      }
    });
    created.transaction(() -> ((TypeLSMVectorIndexBuilder) created.getSchema().buildTypeIndex(TYPE_NAME, new String[] { "vector" })
        .withLSMVectorType().withPageSize(4096)).withDimensions(DIMENSIONS).withQuantization(VectorQuantizationType.INT8)
        .withSimilarity("EUCLIDEAN").create());
    created.close();
  }

  @AfterEach
  void tearDown() {
    if (factory.exists())
      factory.open().drop();
    factory.close();
  }

  @Test
  void firstOpenAfterAKillFollowingABuildWithTheFlushSuspendedCountsEveryRecordOnce() throws Exception {
    final Database database = factory.open();
    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.getPageManager().suspendFlushAndExecute(internal, () -> {
      index(database).build(null, null);
      internal.kill();
    });
    database.close();

    assertFirstAndSecondOpenCount(RECORDS);
  }

  @Test
  void firstOpenAfterAKillFollowingADeleteWithTheFlushSuspendedCountsTheSurvivors() throws Exception {
    final Database database = factory.open();
    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.getPageManager().suspendFlushAndExecute(internal, () -> {
      database.transaction(() -> {
        int deleted = 0;
        for (final var it = database.iterateType(TYPE_NAME, false); it.hasNext() && deleted < 50; deleted++)
          it.next().delete();
      });
      internal.kill();
    });
    database.close();

    assertFirstAndSecondOpenCount(RECORDS - 50);
  }

  /**
   * The WAL replay of an open hands the pages of an entry over in the order the entry lists them, which is not page order. A
   * page holding the live entry of a superseded id, applied after the page holding its tombstone, must not bring it back.
   */
  @Test
  void recoveryReplayOfThePagesInAnyOrderLeavesTheLocationsToTheParse() throws Exception {
    try (final Database database = factory.open()) {
      index(database).build(null, null);
    }

    try (final Database database = factory.open()) {
      final LSMVectorIndex index = index(database);
      for (final MutablePage page : pagesNewestFirst(database, index))
        index.applyReplicatedPageUpdate(page, false);

      assertThat(index.countEntries()).as("entries after the pages were replayed newest first").isEqualTo(RECORDS);
    }
  }

  /**
   * The same order through a replicated transaction (a follower applying the leader's build): the pages of one transaction are
   * applied in page order whatever order they arrive in.
   */
  @Test
  void replicatedPagesOfOneTransactionAreAppliedInPageOrder() throws Exception {
    try (final Database database = factory.open()) {
      final LSMVectorIndex index = index(database);
      index.build(null, null);
      assertThat(index.countEntries()).as("precondition: the build superseded every vector once").isEqualTo(RECORDS);

      final List<MutablePage> pages = pagesNewestFirst(database, index);
      assertThat(pages.size()).as("precondition: the build spans several pages").isGreaterThan(1);
      index.applyReplicatedPageUpdates(pages, true);

      assertThat(index.countEntries()).as("entries after the pages arrived newest first").isEqualTo(RECORDS);
    }
  }

  /**
   * The pages of one replicated transaction can span both files of an index an older build compacted (nothing writes a compacted
   * file any more, so the order is driven directly). The compacted file holds the older entries, so its pages go first whatever
   * order they arrive in: a compacted page holding the live entry of an id, applied after the mutable page holding its later
   * tombstone, would bring the deleted vector back.
   */
  @Test
  void pagesOfBothFilesAreSortedCompactedFileFirstThenByPageNumber() {
    try (final Database database = factory.open()) {
      final int mutableFileId = 7;
      final int compactedFileId = 9;
      final List<MutablePage> pages = new ArrayList<>();
      for (final int[] page : new int[][] { { mutableFileId, 2 }, { compactedFileId, 1 }, { mutableFileId, 0 }, { compactedFileId, 0 },
          { mutableFileId, 1 } })
        pages.add(new MutablePage(new PageId(database, page[0], page[1]), 4096));

      LSMVectorIndex.sortInParseOrder(pages, compactedFileId);

      assertThat(pages).extracting(p -> p.getPageId().getFileId() + ":" + p.getPageId().getPageNumber())
          .containsExactly(compactedFileId + ":0", compactedFileId + ":1", mutableFileId + ":0", mutableFileId + ":1",
              mutableFileId + ":2");

      // No compacted file: page number alone
      LSMVectorIndex.sortInParseOrder(pages, -1);
      assertThat(pages).extracting(p -> p.getPageId().getPageNumber()).containsExactly(0, 0, 1, 1, 2);
    }
  }

  private static List<MutablePage> pagesNewestFirst(final Database database, final LSMVectorIndex index) throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final List<MutablePage> pages = new ArrayList<>();
    for (int pageNumber = index.getTotalPages() - 1; pageNumber >= 0; pageNumber--)
      pages.add(db.getPageManager().getImmutablePage(new PageId(db, index.getFileId(), pageNumber), index.getPageSize(), false, false)
          .modify());
    return pages;
  }

  private void assertFirstAndSecondOpenCount(final long expected) {
    try (final Database reopened = factory.open()) {
      assertThat(reopened.countType(TYPE_NAME, false)).isEqualTo(expected);
      assertThat(index(reopened).countEntries()).as("entries at the first open after the kill").isEqualTo(expected);
    }
    try (final Database reopened = factory.open()) {
      assertThat(index(reopened).countEntries()).as("entries at the second open").isEqualTo(expected);
    }
  }

  private static LSMVectorIndex index(final Database database) {
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(INDEX_NAME)).getIndexesOnBuckets()[0];
  }
}
