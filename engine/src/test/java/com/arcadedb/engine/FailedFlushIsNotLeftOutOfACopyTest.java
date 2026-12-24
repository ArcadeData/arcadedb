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
import com.arcadedb.exception.PageSnapshotException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15918: a committed page whose write failed waits for its retry outside the pending index, so whoever needs the files to be
 * complete (a backup, an HA snapshot, a Raft checkpoint) went ahead without it. It must wait for the retry, or fail.
 */
class FailedFlushIsNotLeftOutOfACopyTest extends TestHelper {
  private final AtomicBoolean diskBroken   = new AtomicBoolean();
  private final AtomicInteger failedWrites = new AtomicInteger();

  @AfterEach
  void removeInjector() {
    PageManager.setPageWriteFaultInjector(null);
  }

  @Test
  void aSnapshotIsRefusedWhileACommittedPageCannotBeWritten() {
    final DatabaseInternal db = commitAPageTheDiskRefuses();
    final long failedBefore = db.getPageManager().getStats().snapshotBarriersFailedFlush;

    assertThatThrownBy(() -> db.getPageManager().openSnapshot(db).close()).isInstanceOf(PageSnapshotException.class)
        .extracting(e -> ((PageSnapshotException) e).getReason()).isEqualTo(PageSnapshotException.Reason.FLUSH_TIMEOUT);

    assertThat(db.getPageManager().getStats().snapshotBarriersFailedFlush).isEqualTo(failedBefore + 1);
    assertThat(db.getPageManager().isSnapshotWindowOpen(db)).isFalse();
    assertThat(db.getPageManager().isPageFlushingSuspended(db)).isFalse();
  }

  @Test
  void theFilesAreNotFrozenWhileACommittedPageCannotBeWritten() {
    final DatabaseInternal db = commitAPageTheDiskRefuses();
    final AtomicBoolean executed = new AtomicBoolean();

    assertThatThrownBy(() -> db.getPageManager().suspendFlushAndExecute(db, () -> executed.set(true)))
        .isInstanceOf(IOException.class).hasMessageContaining("could not be written");

    assertThat(executed).as("the reader of the files must not run").isFalse();
    assertThat(db.getPageManager().isPageFlushingSuspended(db)).isFalse();
  }

  /** The second reader joins the suspension of the first one, without the wait: the page failed while the files were frozen. */
  @Test
  void aReaderJoiningAFreezeIsRefusedToo() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final PageManager pageManager = db.getPageManager();
    final RID rid = createDocument(db);
    final LocalBucket bucket = (LocalBucket) db.getSchema().getBucketById(rid.getBucketId());
    final AtomicBoolean executed = new AtomicBoolean();
    final AtomicBoolean refused = new AtomicBoolean();

    pageManager.suspendFlushAndExecute(db, () -> {
      final MutablePage page = new MutablePage(new PageId(db, bucket.getFileId(), bucket.getTotalPages()), bucket.getPageSize());
      pageManager.getFlushThread().registerFailedFlush(page);
      try {
        pageManager.suspendFlushAndExecute(db, () -> executed.set(true));
      } catch (final IOException e) {
        refused.set(true);
      }
    });

    assertThat(executed).isFalse();
    assertThat(refused).isTrue();
    assertThat(pageManager.isPageFlushingSuspended(db)).isFalse();
  }

  @Test
  void pagesAreNotDeclaredDurableWhileOneCannotBeWritten() {
    final DatabaseInternal db = commitAPageTheDiskRefuses();

    assertThat(db.getPageManager().waitPagesPendingNowOfDatabaseAreFlushed(db, 100)).isFalse();
    assertThat(db.getPageManager().flushAndSyncDatabase(db, 100)).isFalse();
  }

  /** A failure that heals is not a reason to fail the copy: the retry gets the time to write the page. */
  @Test
  void aSnapshotWaitsForThePageOfADiskThatRecovers() throws Exception {
    final DatabaseInternal db = commitAPageTheDiskRefuses();
    diskBroken.set(false);

    try (final PageSnapshot snapshot = db.getPageManager().openSnapshot(db)) {
      assertThat(snapshot).isNotNull();
      assertThat(db.getPageManager().getStats().pagesFailedToFlush).as("the page must be on disk before the snapshot").isZero();
    }
  }

  @Test
  void aFreezeAndACheckpointWaitForThePageOfADiskThatRecovers() throws Exception {
    final DatabaseInternal db = commitAPageTheDiskRefuses();
    diskBroken.set(false);

    assertThat(db.getPageManager().flushAndSyncDatabase(db, 30_000)).isTrue();
    assertThat(db.getPageManager().getStats().pagesFailedToFlush).isZero();

    final AtomicBoolean executed = new AtomicBoolean();
    db.getPageManager().suspendFlushAndExecute(db, () -> executed.set(true));
    assertThat(executed).isTrue();
  }

  private DatabaseInternal commitAPageTheDiskRefuses() {
    final DatabaseInternal db = (DatabaseInternal) database;
    final RID rid = createDocument(db);
    final int fileId = ((LocalBucket) db.getSchema().getBucketById(rid.getBucketId())).getFileId();

    diskBroken.set(true);
    PageManager.setPageWriteFaultInjector(id -> {
      if (diskBroken.get() && id.getFileId() == fileId && db.equals(id.getDatabase())) {
        failedWrites.incrementAndGet();
        throw new IOException("simulated disk failure");
      }
    });
    db.transaction(() -> rid.asDocument(true).modify().set("v", 1).save());
    db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db);
    assertThat(failedWrites.get()).as("the write of the page must have failed").isPositive();
    assertThat(db.getPageManager().getStats().pagesFailedToFlush).isPositive();
    return db;
  }

  private static RID createDocument(final DatabaseInternal db) {
    final RID[] rid = new RID[1];
    db.transaction(() -> {
      db.getSchema().createDocumentType("Doc", 1);
      rid[0] = db.newDocument("Doc").set("v", 0).save().getIdentity();
    });
    db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db);
    return rid[0];
  }
}
