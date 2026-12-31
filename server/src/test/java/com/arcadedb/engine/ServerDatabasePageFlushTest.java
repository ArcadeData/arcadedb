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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.PageManagerFlushThread.DrainOutcome;
import com.arcadedb.exception.PageSnapshotException;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ServerDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16014: the pages in the flush pipeline carry the embedded database, while a server asks about them with the wrapper it holds.
 * Both are the same open database; two instances of the same path are not.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ServerDatabasePageFlushTest extends BaseGraphServerTest {
  private DatabaseInternal       wrapper;
  private DatabaseInternal       embedded;
  private PageManager            pageManager;
  private PageManagerFlushThread flush;

  @BeforeEach
  void createType() {
    wrapper = getServer(0).getDatabaseForOperator(getDatabaseName());
    embedded = wrapper.getEmbedded();
    assertThat(wrapper).isNotSameAs(embedded);
    pageManager = wrapper.getPageManager();
    flush = pageManager.getFlushThread();
    wrapper.getSchema().createDocumentType("Doc", 1);
    pageManager.waitAllPagesOfDatabaseAreFlushed(embedded);
  }

  @AfterEach
  void removeInjectors() {
    PageManager.setPageWriteFaultInjector(null);
    flush.testHookBeforeAFailedFlushIsKept = null;
  }

  @Test
  void theWrapperSeesThePendingPagesOfTheEmbeddedDatabase() {
    flush.setSuspended(wrapper, true);
    try {
      insertDocument();

      final int pending = flush.pageIndex.pendingOf(embedded);
      assertThat(pending).isPositive();
      assertThat(flush.pageIndex.pendingOf(wrapper)).isEqualTo(pending);
      assertThat(flush.pageIndex.scanPendingOf(wrapper)).isEqualTo(pending);
      assertThat(flush.pageIndex.isTracked(wrapper)).isTrue();
      assertThat(flush.hasPendingPagesOfDatabase(wrapper)).isTrue();
    } finally {
      flush.setSuspended(wrapper, false);
    }
    assertThat(pageManager.waitAllPagesOfDatabaseAreFlushed(wrapper)).isTrue();
    assertThat(flush.pageIndex.pendingOf(embedded)).isZero();
  }

  /** The rest of the transaction is on disk, so the snapshot would hold half of it (#15919). */
  @Test
  void aSnapshotAskedThroughTheWrapperIsRefusedOverAPageNeitherWrittenNorRegistered() throws Exception {
    final PageId pageId = pageBeyondTheEnd();
    final Object timeout = wrapper.getConfiguration().getValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    wrapper.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, 200L);
    PageManager.setPageWriteFaultInjector(id -> {
      if (pageId.equals(id))
        throw new IOException("simulated disk failure");
    });
    flush.testHookBeforeAFailedFlushIsKept = () -> {
      throw new InternalError("simulated failure of the registration");
    };
    try {
      pageManager.writePages(List.of(page(pageId)), true);

      assertThatThrownBy(() -> pageManager.openSnapshot(wrapper).close()).isInstanceOf(PageSnapshotException.class)
          .hasMessageContaining("neither written nor kept");
      assertThat(pageManager.isSnapshotWindowOpen(wrapper)).isFalse();
    } finally {
      removeInjectors();
      // Written now, or the close would wait for it
      pageManager.materializePendingFlushOfPage(embedded, pageId);
      wrapper.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, timeout);
    }
    pageManager.openSnapshot(wrapper).close();
  }

  /** The progress of the flush is credited to the embedded database: the wrapper reads the same counter, and its drain ends on it. */
  @Test
  @Timeout(120)
  void theDrainAskedThroughTheWrapperEndsUnderCommitsThatNeverPause() {
    // Not started: the test plays both the flush and the commits
    final PageManagerFlushThread notStarted = new PageManagerFlushThread(pageManager, new ContextConfiguration());
    notStarted.backlogSettleMaxMillis = 50L;
    final AtomicLong flushed = notStarted.flushedPagesPerDatabase.computeIfAbsent(embedded, k -> new AtomicLong());
    assertThat(notStarted.flushedPagesPerDatabase.get(wrapper)).isSameAs(flushed);

    final AtomicBoolean committing = new AtomicBoolean(true);
    notStarted.pageIndex.put(page(new PageId(embedded, 999_888, 0)));
    final Thread commits = new Thread(() -> {
      for (int i = 1; committing.get(); i++) {
        notStarted.pageIndex.put(page(new PageId(embedded, 999_888, i)));
        notStarted.pageIndex.remove(new PageId(embedded, 999_888, i - 1));
        flushed.incrementAndGet();
      }
    });
    commits.start();
    try {
      assertThat(notStarted.waitBacklogOfDatabaseIsFlushed(wrapper, false)).isEqualTo(DrainOutcome.DRAINED);
      assertThat(notStarted.hasPendingPagesOfDatabase(wrapper)).isTrue();
    } finally {
      committing.set(false);
    }
  }

  @Test
  void theFileDroppedThroughTheWrapperLeavesNoPendingPage() throws Exception {
    final PageId pageId = pageBeyondTheEnd();
    flush.setSuspended(wrapper, true);
    try {
      pageManager.writePages(List.of(page(pageId)), true);
      assertThat(flush.pageIndex.pendingOf(embedded)).isEqualTo(1);

      flush.removeAllPagesOfFile(wrapper, pageId.getFileId());

      assertThat(flush.pageIndex.pendingOf(embedded)).isZero();
      assertThat(flush.pageIndex.get(pageId)).isNull();
    } finally {
      flush.setSuspended(wrapper, false);
    }
  }

  @Test
  void theWrappersOfTwoInstancesOfAPathStayDistinct() {
    final String path = "target/databases/" + getClass().getSimpleName() + "-same-path";
    try (final DatabaseFactory factory = new DatabaseFactory(path)) {
      if (factory.exists())
        factory.open().drop();
      final DatabaseInternal stale = (DatabaseInternal) factory.create();
      stale.drop();
      final DatabaseInternal live = (DatabaseInternal) factory.create();
      try {
        final ServerDatabase staleWrapper = new ServerDatabase(getServer(0), stale);
        final ServerDatabase liveWrapper = new ServerDatabase(getServer(0), live);
        assertThat((Object) liveWrapper).isEqualTo(stale);

        final FlushPageIndex index = new FlushPageIndex();
        index.put(page(new PageId(live, 1, 7)));
        assertThat(index.pendingOf(liveWrapper)).isEqualTo(1);
        assertThat(index.pendingOf(staleWrapper)).isZero();

        index.removeAllOfFile(staleWrapper, 1);
        index.removeAllOfDatabase(staleWrapper);
        assertThat(index.pendingOf(liveWrapper)).isEqualTo(1);

        index.removeAllOfDatabase(liveWrapper);
        assertThat(index.isEmpty()).isTrue();
        assertThat(index.isTracked(live)).isFalse();
      } finally {
        live.drop();
      }
    }
  }

  private PageId pageBeyondTheEnd() {
    final LocalBucket bucket = bucket();
    return new PageId(embedded, bucket.getFileId(), bucket.getTotalPages());
  }

  private LocalBucket bucket() {
    return (LocalBucket) embedded.getSchema().getType("Doc").getBuckets(false).getFirst();
  }

  private MutablePage page(final PageId pageId) {
    final int pageSize = bucket().getPageSize();
    return new MutablePage(pageId, pageSize, new byte[pageSize], 1, 0);
  }

  private void insertDocument() {
    wrapper.transaction(() -> wrapper.newDocument("Doc").set("v", 0).save());
  }
}
