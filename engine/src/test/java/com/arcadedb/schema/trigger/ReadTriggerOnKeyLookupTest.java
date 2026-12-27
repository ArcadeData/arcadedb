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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A READ trigger, or a read listener, runs once for each record a lookup by key returns, after the lookup has settled on its records:
 * it can write and commit, replace the record or hide it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ReadTriggerOnKeyLookupTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.setAutoTransaction(true);
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY P.name STRING");
    database.command("sql", "CREATE PROPERTY P.city STRING");
    database.command("sql", "CREATE INDEX ON P (name) UNIQUE");
    database.command("sql", "CREATE INDEX ON P (city) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE L");
    database.command("sql", "INSERT INTO P SET name = 'a', city = 'Rome'");
    database.command("sql", "INSERT INTO P SET name = 'b', city = 'Rome'");
  }

  @ParameterizedTest
  @CsvSource(delimiter = '|', value = { //
      "sql    | SELECT FROM P WHERE name = 'a'                 | 1", //
      "sql    | SELECT FROM P WHERE name IN ['a', 'b']         | 2", //
      "sql    | SELECT FROM P WHERE city = 'Rome'              | 2", //
      "sql    | MATCH {type: P, as: p, where: (name = 'a')} RETURN p | 1", //
      "cypher | MATCH (p:P {name: 'a'}) RETURN p               | 1", //
      "cypher | MATCH (p:P) WHERE p.name IN ['a', 'b'] RETURN p | 2" })
  void aTriggerThatWritesRunsOncePerRecord(final String language, final String query, final int records) throws Exception {
    for (final String event : new String[] { "BEFORE", "AFTER" }) {
      database.command("sql", "CREATE TRIGGER R " + event + " READ ON TYPE P EXECUTE SQL 'INSERT INTO L SET x = 1'");
      assertThat(count(language, query)).as(event).isEqualTo(records);
      database.command("sql", "DROP TRIGGER R");
      assertThat(database.countType("L", false)).as(event).isEqualTo(records);
      database.command("sql", "DELETE FROM L");
    }
  }

  @Test
  void aTriggerThatWritesRunsOnceForALookupByKey() throws Exception {
    for (final String event : new String[] { "BEFORE", "AFTER" }) {
      database.command("sql", "CREATE TRIGGER R " + event + " READ ON TYPE P EXECUTE SQL 'INSERT INTO L SET x = 1'");
      assertThat(finishes(() -> {
        final IndexCursor cursor = database.lookupByKey("P", "name", "a");
        return cursor.hasNext() ? cursor.next().asDocument().getString("name") : null;
      })).as(event).isEqualTo("a");
      database.command("sql", "DROP TRIGGER R");
      assertThat(database.countType("L", false)).as(event).isEqualTo(1);
      database.command("sql", "DELETE FROM L");
    }
  }

  @Test
  void aListenerThatWritesRunsOnce() throws Exception {
    final AtomicInteger calls = new AtomicInteger();
    final AfterRecordReadListener listener = record -> {
      calls.incrementAndGet();
      database.transaction(() -> database.newDocument("L").set("x", 1).save(), false);
      return record;
    };
    database.getSchema().getType("P").getEvents().registerListener(listener);
    try {
      assertThat(count("sql", "SELECT FROM P WHERE name = 'a'")).isEqualTo(1);
    } finally {
      database.getSchema().getType("P").getEvents().unregisterListener(listener);
    }
    assertThat(calls.get()).isEqualTo(1);
    assertThat(database.countType("L", false)).isEqualTo(1);
  }

  @Test
  void noListenerStartsOnceTheStatementIsCancelled() {
    final AtomicInteger calls = new AtomicInteger();
    final RunningQueryRegistry registry = new RunningQueryRegistry();
    try (final RunningQuery statement = registry.register(database.getName(), "admin", "test", null, null, RunningQuery.Client.NONE)) {
      final AfterRecordReadListener listener = record -> {
        calls.incrementAndGet();
        statement.terminate("root");
        return record;
      };
      database.getSchema().getType("P").getEvents().registerListener(listener);
      try {
        assertThatThrownBy(() -> rows("sql", "SELECT FROM P WHERE name IN ['a', 'b']")).isInstanceOf(QueryTerminatedException.class);
      } finally {
        database.getSchema().getType("P").getEvents().unregisterListener(listener);
      }
    }
    assertThat(calls.get()).isEqualTo(1);
  }

  @Test
  void aListenerHidesARecordFromTheLookup() throws Exception {
    final RID hidden = database.query("sql", "SELECT FROM P WHERE name = 'a'").next().getIdentity().get();
    final BeforeRecordReadListener before = rid -> !rid.equals(hidden);
    database.getSchema().getType("P").getEvents().registerListener(before);
    try {
      assertOnlyBIsServed();
    } finally {
      database.getSchema().getType("P").getEvents().unregisterListener(before);
    }

    final AfterRecordReadListener after = record -> record.getIdentity().equals(hidden) ? null : record;
    database.getSchema().getType("P").getEvents().registerListener(after);
    try {
      assertOnlyBIsServed();
    } finally {
      database.getSchema().getType("P").getEvents().unregisterListener(after);
    }
    assertThat(count("sql", "SELECT FROM P WHERE name = 'a'")).isEqualTo(1);
  }

  private void assertOnlyBIsServed() throws Exception {
    // Twice in one transaction: the record a listener hid is not served by the second read either
    database.transaction(() -> {
      for (int i = 0; i < 2; i++) {
        assertThat(rows("sql", "SELECT FROM P WHERE name = 'a'")).isZero();
        assertThat(rows("sql", "SELECT FROM P WHERE name IN ['a', 'b']")).isEqualTo(1);
        assertThat(rows("cypher", "MATCH (p:P {name: 'a'}) RETURN p")).isZero();
        assertThat(database.lookupByKey("P", "name", "a").hasNext()).isFalse();
      }
    });
  }

  @Test
  void aListenerReplacesTheRecordOfTheLookup() {
    final AfterRecordReadListener listener = record -> {
      final MutableDocument copy = ((Document) record).modify();
      copy.set("city", "masked");
      return copy;
    };
    database.getSchema().getType("P").getEvents().registerListener(listener);
    try {
      database.transaction(() -> {
        assertThat(database.query("sql", "SELECT FROM P WHERE name = 'a'").next().<String>getProperty("city")).isEqualTo("masked");
        assertThat(database.query("cypher", "MATCH (p:P {name: 'a'}) RETURN p.city AS city").next().<String>getProperty("city"))
            .isEqualTo("masked");
        assertThat(database.lookupByKey("P", "name", "a").next().asDocument().getString("city")).isEqualTo("masked");
      });
    } finally {
      database.getSchema().getType("P").getEvents().unregisterListener(listener);
    }
  }

  private int count(final String language, final String query) throws Exception {
    return finishes(() -> rows(language, query));
  }

  private int rows(final String language, final String query) {
    int rows = 0;
    try (final ResultSet result = database.query(language, query)) {
      for (; result.hasNext(); rows++)
        result.next();
    }
    return rows;
  }

  /** Runs on a thread of its own, with a bound on the time. */
  private <T> T finishes(final Callable<T> body) throws Exception {
    final Database db = database;
    final FutureTask<T> task = new FutureTask<>(() -> {
      db.setAutoTransaction(true);
      return body.call();
    });
    final Thread thread = new Thread(task, "read-trigger-lookup");
    thread.setDaemon(true);
    thread.start();
    try {
      return task.get(2, TimeUnit.MINUTES);
    } catch (final ExecutionException e) {
      throw e.getCause() instanceof Exception cause ? cause : e;
    }
  }
}
