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
package com.arcadedb.database.async;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DocumentCallback;
import com.arcadedb.database.Identifiable;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.Iterator;
import java.util.concurrent.CountDownLatch;

public class DatabaseAsyncBrowseIterator extends DatabaseAsyncAbstractTask {
  public final CountDownLatch                   semaphore;
  public final DocumentCallback                 callback;
  public final Iterator<? extends Identifiable> iterator;

  public DatabaseAsyncBrowseIterator(final CountDownLatch semaphore, final DocumentCallback callback,
      final Iterator<? extends Identifiable> iterator) {
    this.semaphore = semaphore;
    this.callback = callback;
    this.iterator = iterator;
  }

  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    try {
      while (iterator.hasNext()) {
        if (!callback.onRecord(iterator.next().asDocument()))
          break;

        // isAborting(), not isShutdown(): same silent truncation on a retired worker as DatabaseAsyncScanBucket (#7004)
        if (async.isAborting())
          break;
      }
    } finally {
      // A SCAN STOPPED BEFORE ITS END GIVES ITS READ-AHEAD BACK HERE, AFTER ITS LAST READ: THE CALLER CANNOT KNOW WHEN THAT IS (#15811)
      ScanPressureReporter.release(iterator);
    }
  }

  @Override
  public void completed() {
    // UNLOCK THE CALLER THREAD. The worker invokes completed() after execute() but also when the
    // task is dropped during shutdown (#4954), so the browsing caller never hangs on the latch.
    semaphore.countDown();
  }

  @Override
  public boolean writesToSharedBatch() {
    // #7615 review: a pure read (iterator.next()) - never writes to the shared batch transaction, so must
    // not disable a periodic-boundary retry-by-replay just for sharing a worker with buffered commands.
    return false;
  }

  @Override
  public String toString() {
    return "BrowseIterator(" + iterator + ")";
  }
}
