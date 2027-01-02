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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.utility.RetryBackoff;

import java.util.concurrent.locks.Lock;
import java.util.function.Supplier;

/**
 * Runs again a write that lost a race with another writer. A {@code mongod} retries a single write that conflicts with a concurrent one
 * by itself: outside a multi-document transaction a client never sees a {@code WriteConflict}, and a driver does not retry one. The
 * engine detects such a conflict (two commits that change the same page, a commit that cannot take the file locks of the other) when
 * the transaction commits, and a command that has run in one transaction of its own has nothing left once that one is rolled back, so
 * it can only be run again from the start.
 * <p>
 * The attempts are separated by the randomized backoff the engine's own retry loops use ({@link GlobalConfiguration#TX_RETRY_DELAY}),
 * and are bounded so that a conflict that does not go away, a lock held for good by a writer of another protocol, is still answered
 * to the client as the {@code WriteConflict} it is.
 * With the defaults a wait is a random time up to 100 ms, so a command that conflicts on every attempt is answered after 5 seconds on
 * average and 10 at most, the time of its own attempts aside.
 * <p>
 * What a retried command pays again, and what it does not get back: the record listeners are called again for the records of the
 * attempt that was rolled back (what they wrote in the transaction went with it, only state they keep outside it sees the call
 * twice), and the regular expression time of the command ({@code arcadedb.command.regexTimeout}) is one budget for all the attempts,
 * since it bounds what one command may cost the server, however many times it had to start over.
 */
final class MongoWriteConflicts {
  /** The attempts of one transaction: more than the engine's default of {@link GlobalConfiguration#TX_RETRIES}, which a hot document runs out of. */
  static final int MAX_ATTEMPTS = 100;

  private MongoWriteConflicts() {
  }

  /**
   * Runs {@code transaction} until it commits, or until it has conflicted {@link #MAX_ATTEMPTS} times.
   *
   * @param held        the lock of the collection's unique indexes the caller holds, or {@code null} when it holds none. It is given
   *                    back while an attempt waits for the next one, and taken again before it: no transaction is open then, and a
   *                    waiting retry must not keep whoever builds an index of the collection (and, behind it, every other write of
   *                    the collection) waiting with it
   * @param upserts     whether the transaction may create a document its filter did not find. Two such upserts of one key both miss
   *                    it and both create it, and the unique index refuses the second at its commit with a duplicated key, not with
   *                    a conflict: it is run again once, as {@code mongod} does, and finds the document to update. A genuine
   *                    duplicate fails again the same way and is reported
   * @param transaction one whole transaction: it MUST begin its own, commit it, and leave none open when it fails. Nothing it did
   *                    is left behind by a failed attempt, so running it again starts from the same state. Work done in a
   *                    transaction the caller holds would not be undone, and must not be passed here
   */
  static <T> T retry(final Database database, final Lock held, final boolean upserts, final Supplier<T> transaction) {
    final TransactionRetryPolicy policy = TransactionRetryPolicy.onThisNode();
    for (int attempt = 1; ; attempt++)
      try {
        return transaction.get();
      } catch (final NeedRetryException e) {
        if (attempt >= MAX_ATTEMPTS || !policy.mayRetry(e))
          throw e;
        backoff(database, held, attempt);
      } catch (final DuplicatedKeyException e) {
        // ONE more attempt per duplicated key for the whole loop, however many conflicts it also goes through: the policy
        // remembers the keys it has retried (#14189)
        if (!upserts || attempt >= MAX_ATTEMPTS || !policy.mayRetry(e))
          throw e;
        backoff(database, held, attempt);
      }
  }

  /**
   * Waits before the attempt that follows the {@code attempt}-th, without the caller's lock. Every caller holds it once: were it held
   * twice by the thread, giving it back once would release nothing, and the wait would only be as it was before, under the lock.
   */
  private static void backoff(final Database database, final Lock held, final int attempt) {
    final ContextConfiguration configuration = database.getConfiguration();
    if (held != null)
      held.unlock();
    try {
      RetryBackoff.sleep(attempt - 1, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
          configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY));
    } finally {
      if (held != null)
        // noopengrep: lock-not-released-in-finally - taken back: the caller entered holding it and its finally releases it
        held.lock();
    }
  }
}
