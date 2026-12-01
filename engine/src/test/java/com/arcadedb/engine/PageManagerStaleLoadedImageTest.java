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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A reader that read an image of a page from the file, and is overtaken by a commit of a newer version that is flushed and evicted from the
 * read cache before the reader offers its image, must not put the older image in the cache: the cache answers the version probe of the next
 * commit, and a transaction built on the older image would pass the check and overwrite the committed version.
 */
class PageManagerStaleLoadedImageTest extends TestHelper {

  @AfterEach
  void clearHook() {
    PageManager.TEST_LOADED_IMAGE_HOOK = null;
  }

  @Test
  void anImageReadBeforeACommitIsNotCachedOverTheCommittedVersion() {
    database.transaction(() -> database.getSchema().createDocumentType("StaleImage"));
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("StaleImage").set("v", 1).save().getIdentity());

    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid[0].getBucketId());
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final PageId pageId = new PageId(database, bucket.getFileId(), 0);
    final int pageSize = bucket.getPageSize();

    pageManager.waitAllPagesOfDatabaseAreFlushed(database);
    final int versionBefore;
    try {
      versionBefore = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
    } catch (final java.io.IOException e) {
      throw new IllegalStateException(e);
    }
    pageManager.removePageFromCache(pageId);

    final Thread reader = Thread.currentThread();
    final AtomicBoolean fired = new AtomicBoolean();
    PageManager.TEST_LOADED_IMAGE_HOOK = id -> {
      if (Thread.currentThread() != reader || !id.equals(pageId) || !fired.compareAndSet(false, true))
        return;
      // The reader holds the image of the file. Another transaction commits a newer version, which is flushed and evicted from the cache
      // before the reader offers its image
      final Thread writer = new Thread(() -> database.transaction(() -> database.lookupByRID(rid[0], true).asDocument().modify().set("v", 2).save()));
      writer.start();
      try {
        writer.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      pageManager.waitAllPagesOfDatabaseAreFlushed(database);
      pageManager.removePageFromCache(pageId);
    };

    try {
      final int firstVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
      assertThat(fired.get()).isTrue();
      PageManager.TEST_LOADED_IMAGE_HOOK = null;

      final int committedVersion = pageManager.getMostRecentVersionOfPage(pageId, pageSize);
      assertThat(firstVersion).as("the reader must not answer with the older image it held").isGreaterThan(versionBefore);
      assertThat(committedVersion).as("the version probe must see the committed version, not the older image the reader held").isGreaterThan(versionBefore);
      assertThat(database.lookupByRID(rid[0], true).asDocument().getInteger("v")).isEqualTo(2);
    } catch (final java.io.IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
