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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The monitor that serializes the constraint statements of a database (issue #15848). Two instances opened one after the other on
 * the same path are equal, so a monitor kept in a weak map under the first one went away when the first one was collected, while
 * the statements of the second one were using it: two statements then ran at the same time, and the second one to declare the
 * property was refused with "already exists".
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherConstraintMonitorTest extends TestHelper {
  private static final int THREADS = 8;

  @Test
  void aReopenedDatabaseDoesNotShareTheMonitorOfTheInstanceBefore() {
    final Object before = CypherConstraintRegistry.lockFor((DatabaseInternal) database);
    assertThat(CypherConstraintRegistry.lockFor((DatabaseInternal) database)).isSameAs(before);
    assertThat(CypherConstraintRegistry.lockFor(((DatabaseInternal) database).getEmbedded())).isSameAs(before);

    reopenDatabase();

    assertThat(CypherConstraintRegistry.lockFor((DatabaseInternal) database)).isNotSameAs(before);
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void concurrentConstraintsAreSerializedWhileTheInstanceBeforeIsCollected() throws Exception {
    // the instance before runs a constraint statement, then it is closed and left to the garbage collector
    command("CREATE CONSTRAINT FOR (n:Before) REQUIRE n.p IS NOT NULL");
    final WeakReference<Database> before = new WeakReference<>(database);
    reopenDatabase();
    database.getSchema().createVertexType("L");

    final List<Throwable> failures = new CopyOnWriteArrayList<>();
    final List<Thread> threads = new ArrayList<>(THREADS);
    final Object monitor = CypherConstraintRegistry.lockFor((DatabaseInternal) database);
    // half of the statements queue on the monitor in use, the other half come after the collection
    synchronized (monitor) {
      startStatements(threads, failures, THREADS / 2);
      for (final Thread thread : threads)
        while (thread.getState() != Thread.State.BLOCKED && thread.isAlive())
          Thread.sleep(1);

      for (int i = 0; i < 100 && before.get() != null; i++) {
        System.gc();
        Thread.sleep(10);
      }

      assertThat(CypherConstraintRegistry.lockFor((DatabaseInternal) database)).isSameAs(monitor);
      startStatements(threads, failures, THREADS / 2);
    }
    for (final Thread thread : threads)
      thread.join();

    assertThat(failures).isEmpty();
    final List<Object> names = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "SHOW CONSTRAINTS")) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    assertThat(names).containsExactlyInAnyOrder("constraint_Before_p_existence", "constraint_L_p_existence");
    // the statement that declared the property is the one recorded, so dropping its constraint takes the property back
    command("DROP CONSTRAINT constraint_L_p_existence");
    assertThat(database.getSchema().getType("L").getPropertyIfExists("p")).isNull();
  }

  private void startStatements(final List<Thread> threads, final List<Throwable> failures, final int count) throws InterruptedException {
    final CountDownLatch started = new CountDownLatch(count);
    for (int i = 0; i < count; i++) {
      final Thread thread = new Thread(() -> {
        started.countDown();
        try {
          command("CREATE CONSTRAINT FOR (n:L) REQUIRE n.p IS NOT NULL");
        } catch (final Throwable e) {
          failures.add(e);
        }
      });
      threads.add(thread);
      thread.start();
    }
    started.await();
  }

  private void command(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
