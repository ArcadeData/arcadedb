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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14060: a read answered through an index while another thread drops and creates indexes of the type does not fail: the
 * statement is planned again when its index is gone by the time it reads it, as a SQL SELECT is (issues #9331, #9615). What such a
 * read answers is not asserted here, only that it answers, or is refused as stale after the three attempts a statement gets.
 */
@Tag("slow")
class CypherReadDuringIndexDropIssue14060Test extends TestHelper {
  private static final int ROUNDS = 150;

  @Test
  void aReadNeverFailsBecauseItsIndexWasDropped() throws Exception {
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, 2000) AS i CREATE (:L {id: i, p: i % 100})"));

    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicInteger reads = new AtomicInteger();
    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final String[] readers = {
        "MATCH (n:L {p: 5}) RETURN count(n) AS c",
        "MATCH (n:L) WHERE n.p > 90 RETURN count(n) AS c",
        "MATCH (n:L) WHERE n.p IN [1, 2, 3] RETURN count(n) AS c",
        "MATCH (n:L) RETURN max(n.p) AS c",
        "MATCH (n:L) WHERE n.p >= 95 RETURN n.id AS id ORDER BY n.p LIMIT 5" };
    final List<Thread> threads = new ArrayList<>();
    for (final String reader : readers)
      threads.add(new Thread(() -> {
        while (!stop.get())
          try (final ResultSet rs = database.query("opencypher", reader)) {
            while (rs.hasNext())
              rs.next();
            reads.incrementAndGet();
          } catch (final Throwable e) {
            // Three attempts in all is the limit (StaleIndexRetryResultSet.MAX_ATTEMPTS), and the DDL below never rests, so a read can meet
            // a dropped index on every one of them: that StaleIndexException is the documented answer, not a failure. Any other error
            // is: a retry that does not apply to it, a refusal that is not a stale index.
            if (CauseChain.find(e, StaleIndexException.class) == null)
              failures.add(e);
          }
      }));
    threads.forEach(Thread::start);

    try {
      for (int i = 0; i < ROUNDS; i++) {
        database.command("opencypher", "CREATE INDEX i1 IF NOT EXISTS FOR (n:L) ON (n.p)");
        database.command("opencypher", "DROP INDEX i1 IF EXISTS");
      }
    } finally {
      stop.set(true);
      for (final Thread thread : threads)
        thread.join();
    }

    if (!failures.isEmpty())
      throw new AssertionError(failures.size() + " failure(s) beside " + reads.get() + " completed reads, distinct: "
          + failures.stream().map(e -> String.valueOf(e.getMessage()).replace('\n', ' ')).distinct().limit(8).toList(), failures.getFirst());
    assertThat(reads.get()).as("the readers must have run").isGreaterThan(0);
  }
}
