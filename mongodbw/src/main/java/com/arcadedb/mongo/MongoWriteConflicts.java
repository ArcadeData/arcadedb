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
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.utility.RetryBackoff;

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
 */
final class MongoWriteConflicts {
  /** The attempts of one transaction: more than the engine's default of {@link GlobalConfiguration#TX_RETRIES}, which a hot document runs out of. */
  static final int MAX_ATTEMPTS = 100;

  private MongoWriteConflicts() {
  }

  /**
   * Runs {@code transaction} until it commits, or until it has conflicted {@link #MAX_ATTEMPTS} times.
   *
   * @param transaction one whole transaction: it begins it, commits it, and leaves none open when it fails. Nothing it did is left
   *                    behind by a failed attempt, so running it again starts from the same state
   */
  static <T> T retry(final Database database, final Supplier<T> transaction) {
    final ContextConfiguration configuration = database.getConfiguration();
    final TransactionRetryPolicy policy = TransactionRetryPolicy.onThisNode();
    for (int attempt = 1; ; attempt++)
      try {
        return transaction.get();
      } catch (final NeedRetryException e) {
        if (attempt >= MAX_ATTEMPTS || !policy.mayRetry(e))
          throw e;
        RetryBackoff.sleep(attempt - 1, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
            configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY));
      }
  }
}
