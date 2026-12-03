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
package com.arcadedb.postgres;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement the emulated catalog answers runs under the same limits as a statement of the query engine: the command timeout of
 * the request or of the database, and a cancel or a termination of the running statement.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostgresCatalogStatementLimitsTest {
  private static final String DATABASE_PATH = "./target/databases/PostgresCatalogStatementLimitsTest";
  private static final String USER          = "root";

  /** Rows enough that reading them takes far longer than the millisecond the timeout tests allow. */
  private static final String MANY_ROWS = "SELECT count(*) AS c FROM (SELECT i FROM generate_series(1, 200000) s(i) WHERE i > 0) pg_rows";

  private Database database;

  @BeforeEach
  void createDatabase() {
    final DatabaseFactory factory = new DatabaseFactory(DATABASE_PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
  }

  @AfterEach
  void dropDatabase() {
    CommandTimeoutOverride.clear();
    if (database != null && database.isOpen())
      database.drop();
  }

  @Test
  void theCommandTimeoutOfTheRequestApplies() {
    CommandTimeoutOverride.set(1);
    assertThatThrownBy(() -> PostgresCatalog.resolve(MANY_ROWS, database, USER)).isInstanceOf(TimeoutException.class)
        .hasMessageContaining("arcadedb.command.timeout");
  }

  @Test
  void theCommandTimeoutOfTheDatabaseApplies() {
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 1L);
    assertThatThrownBy(() -> PostgresCatalog.resolve(MANY_ROWS, database, USER)).isInstanceOf(TimeoutException.class);
  }

  @Test
  void aSetOperationNamingNoCatalogRelationStopsAtTheCommandTimeoutToo() {
    CommandTimeoutOverride.set(1);
    assertThatThrownBy(() -> PostgresCatalog.resolve(
        "SELECT i FROM generate_series(1, 100000) s(i) UNION SELECT i FROM generate_series(1, 100000) t(i)", database, USER))
        .isInstanceOf(TimeoutException.class);
  }

  @Test
  void aTerminatedStatementStopsInEveryKindOfCatalogAnswer() {
    try (final RunningQuery statement = new RunningQueryRegistry().register(database.getName(), USER, "test", null, null,
        RunningQuery.Client.NONE)) {
      statement.terminate("the test");

      assertThatThrownBy(() -> PostgresCatalog.resolve("SELECT count(*) FROM pg_class", database, USER)).as("catalog query")
          .isInstanceOf(QueryTerminatedException.class);
      assertThatThrownBy(() -> PostgresCatalog.resolve("SELECT 1 UNION SELECT 2", database, USER)).as("set operation")
          .isInstanceOf(QueryTerminatedException.class);
      assertThatThrownBy(() -> PostgresCatalog.resolveProbe("SELECT pg_catalog.pg_backend_pid()", database, USER, null))
          .as("session probe").isInstanceOf(QueryTerminatedException.class);
    }
  }

  @Test
  void aStatementInsideItsLimitsIsAnswered() {
    // Under a timeout it does not reach, and with no timeout and no running statement at all, as an embedded caller has
    for (final long timeout : new long[] { 600_000L, 0L }) {
      CommandTimeoutOverride.set(timeout);
      final PostgresCatalog.Answer answer = PostgresCatalog.resolve(MANY_ROWS, database, USER);
      assertThat(answer.rows).hasSize(1);
      assertThat(answer.rows.get(0).get("c")).isEqualTo(200_000L);
    }

    // And while it is listed as running and nobody asked it to stop
    try (final RunningQuery statement = new RunningQueryRegistry().register(database.getName(), USER, "test", null, null,
        RunningQuery.Client.NONE)) {
      assertThat(PostgresCatalog.resolve(MANY_ROWS, database, USER).rows.get(0).get("c")).isEqualTo(200_000L);
      assertThat(statement.isTerminated()).isFalse();
    }
  }

  @Test
  void theElementsAnArrayIsComparedWithCountAgainstTheWorkBudget() {
    // 10,000 rows, each compared with 10,000 elements none of which it equals: more than one statement may spend
    assertThatThrownBy(() -> PostgresCatalog.resolve(comparedWithAnArray("10001, 20000", "i"), database, USER))
        .isInstanceOf(PostgresCatalog.WorkLimitExceeded.class);

    // A comparison that is decided by the first element pays for that one, not for the whole array
    final PostgresCatalog.Answer decidedEarly = PostgresCatalog.resolve(comparedWithAnArray("1, 10000", "i * 0 + 1"), database,
        USER);
    assertThat(decidedEarly.rows.get(0).get("c")).isEqualTo(10_000L);
  }

  @Test
  void aLongLoopWithinOneEvaluationAsksWhetherTheStatementStopped() {
    final List<Object> array = new ArrayList<>(Collections.nCopies(5_000, 0L));
    for (final String text : List.of("1 = ANY (a)", "1 <> ALL (a)", "1 IN (" + "0, ".repeat(4_999) + "0)")) {
      final PostgresCatalogExpression expression = PostgresCatalogExpression.parse(PostgresCatalogToken.tokenize(text));
      final AtomicInteger asked = new AtomicInteger();
      final PostgresCatalogExpression.Resolver resolver = new PostgresCatalogExpression.Resolver() {
        @Override
        public Object column(final String qualifier, final String name) {
          return array;
        }

        @Override
        public Object function(final String name, final List<Object> arguments) {
          return PostgresCatalogExpression.UNKNOWN;
        }

        @Override
        public void checkStopped(final int iteration) {
          if (iteration > 1_000)
            throw new QueryTerminatedException("stopped");
          asked.incrementAndGet();
        }
      };

      assertThatThrownBy(() -> expression.evaluate(resolver)).as(text.substring(0, 11)).isInstanceOf(QueryTerminatedException.class);
      assertThat(asked.get()).as(text.substring(0, 11)).isEqualTo(1_001);
    }
  }

  @Test
  void everyRowASetOperationKeysAsksWhetherTheStatementStopped() {
    final List<List<Object>> rows = new ArrayList<>();
    for (long i = 0; i < 100; i++)
      rows.add(List.of(i));

    for (final String operator : List.of("UNION", "INTERSECT", "EXCEPT")) {
      final AtomicInteger asked = new AtomicInteger();
      PostgresCatalogRowSets.combine(List.of(operator), List.of(false), List.of(rows, rows), units -> {
        if (units == 0)
          asked.incrementAndGet();
      });
      assertThat(asked.get()).as(operator).isEqualTo(200);
    }
  }

  /** The rows of the series {@code series} whose {@code value} equals an element of the array of the numbers 1 to 10,000. */
  private static String comparedWithAnArray(final String series, final String value) {
    return "SELECT count(*) AS c FROM (SELECT i FROM (SELECT array_agg(j) AS a FROM generate_series(1, 10000) t(j)) x,"
        + " generate_series(" + series + ") s(i) WHERE " + value + " = ANY (a)) pg_rows";
  }
}
