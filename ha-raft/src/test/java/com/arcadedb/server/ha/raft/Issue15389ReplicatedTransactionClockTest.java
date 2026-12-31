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
package com.arcadedb.server.ha.raft;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15389 on a replicated database: the statements a nested transaction ran stay statements of the outer one when its commit
 * runs an after-commit callback that begins and ends a transaction of its own, so the next statement of the outer transaction reads
 * its own clock, not the transaction clock.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15389ReplicatedTransactionClockTest extends BaseRaftHATest {

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Test
  void anAfterCommitCallbackTransactionDoesNotResetTheStatementsOfTheNestedOne() throws InterruptedException {
    final int leaderIndex = findLeaderIndex();
    assertThat(leaderIndex).as("leader elected").isGreaterThanOrEqualTo(0);
    final Database db = getServerDatabase(leaderIndex, getDatabaseName());

    db.begin();
    try {
      db.begin();
      final Object first = row(db, "RETURN datetime() AS v").getProperty("v");
      ((DatabaseInternal) db).getTransaction().addAfterCommitCallback(() -> {
        db.begin();
        db.commit();
      });
      db.commit();
      // the clock has microsecond resolution: a few milliseconds are enough for the next reading to differ
      Thread.sleep(5);
      final Result second = row(db, "RETURN datetime() AS v, datetime.transaction() AS tx");
      assertThat(second.<Object>getProperty("tx")).isEqualTo(first);
      assertThat(second.<Object>getProperty("v")).isNotEqualTo(first);
    } finally {
      db.rollback();
    }
  }

  private static Result row(final Database db, final String query) {
    try (final ResultSet result = db.command("opencypher", query)) {
      return result.next();
    }
  }
}
