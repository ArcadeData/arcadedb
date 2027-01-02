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
package com.arcadedb.mongo;

import com.arcadedb.database.Database;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Lock;

/**
 * The locks a write command of the MongoDB protocol holds while its transaction runs: the shared lock of the unique indexes of its
 * collection and of every collection that one extends ({@link MongoDBCollectionWrapper#idIndexLock}). A unique index of a collection
 * is on the records of its subtypes too, so whoever builds one, and corrects the keys it is on, keeps out the writes of all of them
 * with the one exclusive lock of the collection: also those of a subtype that was attached after the build began (issue #16071).
 * <p>
 * The locks are always taken in the order of the names, as the exclusive ones of a build are, and never while another one is held
 * out of that order: a write and a build cannot wait for each other. Nothing exclusive is ever asked for while a shared lock is held:
 * what needs one (the {@code _id} index to build, keys to correct) is done with every lock given back, and the locks are taken again
 * after it.
 * <p>
 * Once the locks are held, the write looks again at what it relies on, because a build it waited for may have changed it: the
 * collections it extends, and whether the keys of the collection and of each of those have been corrected
 * ({@link MongoDBCollectionWrapper#isToReconcile}). Keys that have not are corrected before the write goes on, once per collection
 * for one acquisition. When they cannot be corrected now (the correction failed a moment ago, the user may not run it, the server is
 * an HA follower) the write goes on with the indexes as they are, as it does for the collection itself: the record that has no key is
 * reported by the correction that succeeds later.
 * <p>
 * Not thread safe: the locks belong to the thread that runs the command.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class MongoWriteLocks {
  private final Database database;
  private final String   collectionName;
  private List<String>   names = List.of();
  private List<Lock>     held  = List.of();

  private MongoWriteLocks(final Database database, final String collectionName) {
    this.database = database;
    this.collectionName = collectionName;
  }

  /**
   * Takes the locks of a write of {@code collectionName}, a collection that exists. The caller holds no lock of a collection, and
   * gives these back with {@link #release()}.
   *
   * @param prepareIdIndex whether the write inserts, and so has the {@code _id} index built first when the collection has none
   */
  static MongoWriteLocks acquire(final Database database, final String collectionName, final boolean prepareIdIndex) {
    final MongoWriteLocks locks = new MongoWriteLocks(database, collectionName);
    locks.acquire(prepareIdIndex);
    return locks;
  }

  /** Takes the locks again after {@link #release()}, for the next attempt of a write that conflicted. */
  void acquire() {
    acquire(false);
  }

  /** Gives back every lock. Does nothing when none is held. */
  void release() {
    final List<Lock> locks = held;
    held = List.of();
    names = List.of();
    MongoDBCollectionWrapper.unlock(locks);
  }

  private void acquire(final boolean prepareIdIndex) {
    boolean idIndexTried = !prepareIdIndex;
    // each collection is corrected once: one that cannot be is not read again and again by the same command
    List<String> corrected = null;
    while (true) {
      lockShared();
      final boolean build;
      final String uncorrected;
      try {
        build = !idIndexTried && !MongoDBCollectionWrapper.idIndexReady(database, collectionName);
        uncorrected = build ? null : firstToReconcile(corrected);
      } catch (final RuntimeException e) {
        // nothing is left locked by a command that fails here
        release();
        throw e;
      }
      if (!build && uncorrected == null)
        return;

      release();
      if (build) {
        // one attempt, as before: a build that fails, or that this user may not run, leaves the insert to check the _id by hand
        idIndexTried = true;
        MongoDBCollectionWrapper.ensureIdIndexLocked(database, collectionName);
      } else {
        if (corrected == null)
          corrected = new ArrayList<>(names.size() + 1);
        corrected.add(uncorrected);
        MongoDBCollectionWrapper.reconcileKeysIfNeeded(database, uncorrected);
      }
    }
  }

  /** The first collection, of the ones whose locks are held, whose keys are to be corrected and were not tried by this acquisition. */
  private String firstToReconcile(final List<String> tried) {
    for (int i = 0; i < names.size(); i++) {
      final String name = names.get(i);
      if ((tried == null || !tried.contains(name)) && MongoDBCollectionWrapper.isToReconcile(database, name))
        return name;
    }
    return null;
  }

  /**
   * Takes the shared locks of the collection and of the ones it extends, in the order of their names. The collections it extends are
   * read again once the locks are held: when another protocol changed them meanwhile the locks are not the ones to hold, and are
   * taken again.
   */
  private void lockShared() {
    while (true) {
      final List<String> wanted = MongoDBCollectionWrapper.writeLockNames(database, collectionName);
      final List<Lock> locks = new ArrayList<>(wanted.size());
      boolean taken = false;
      try {
        for (int i = 0; i < wanted.size(); i++) {
          final Lock lock = MongoDBCollectionWrapper.idIndexLock(database, wanted.get(i)).readLock();
          lock.lock();
          locks.add(lock);
        }
        if (wanted.equals(MongoDBCollectionWrapper.writeLockNames(database, collectionName))) {
          names = wanted;
          held = locks;
          taken = true;
          return;
        }
      } finally {
        if (!taken)
          MongoDBCollectionWrapper.unlock(locks);
      }
    }
  }
}
