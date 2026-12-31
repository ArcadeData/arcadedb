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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.opencypher.procedures.periodic.PeriodicJobs;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The background jobs of {@code apoc.periodic.*} (issue #14009): submit, repeat, countdown, list and cancel. The semantics are the ones of APOC 5.26 (Periodic.java,
 * PeriodicUtils.java), with the limits a server needs: a cap on the jobs, a minimum rate, the principal of the submitter and the declaration of the statement given as text.
 */
@Timeout(60)
class CypherApocPeriodicJobsIssue14009Test extends TestHelper {
  private static final String ADMIN_STATEMENT = "'CREATE USER probe SET PASSWORD \\'x\\''";

  @AfterEach
  void cancelEveryJob() {
    if (!database.isOpen())
      return;
    for (final List<Object> row : rows("CALL apoc.periodic.list() YIELD name RETURN name"))
      rows("CALL apoc.periodic.cancel('" + row.getFirst() + "') YIELD name RETURN name");
  }

  @Test
  void submitRunsTheStatementInTheBackgroundAndAnswersTheJob() {
    final Result job = first("CALL apoc.periodic.submit('s1', 'CREATE (:PJ {x: 1})') YIELD name, delay, rate, done, cancelled RETURN name, delay, rate, done, cancelled");
    assertThat((String) job.getProperty("name")).isEqualTo("s1");
    assertThat(((Number) job.getProperty("delay")).longValue()).isZero();
    assertThat(((Number) job.getProperty("rate")).longValue()).isZero();
    assertThat((Boolean) job.getProperty("cancelled")).isFalse();

    awaitCount("PJ", 1);
    awaitDone("s1");
    assertThat(rows("CALL apoc.periodic.list() YIELD name, done, cancelled RETURN name, done, cancelled")).containsExactly(List.of("s1", true, false));
  }

  @Test
  void submitBindsTheParams() {
    rows("CALL apoc.periodic.submit('s2', 'CREATE (:PJP {x: $x})', {params: {x: 7}}) YIELD name RETURN name");
    awaitCount("PJP", 1);
    assertThat(rows("MATCH (n:PJP) RETURN n.x AS x")).containsExactly(List.of(7L));
  }

  @Test
  void aSubmittedNameThatIsTakenReplacesTheJob() {
    rows("CALL apoc.periodic.submit('same', 'CREATE (:PJR {v: 1})') YIELD name RETURN name");
    awaitDone("same");
    rows("CALL apoc.periodic.submit('same', 'CREATE (:PJR {v: 2})') YIELD name RETURN name");
    awaitCount("PJR", 2);
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).containsExactly(List.of("same"));
  }

  @Test
  void aParamsArgumentThatIsNotAMapIsRefusedEvenInAnOptionalCall() {
    assertThatThrownBy(() -> rows("OPTIONAL CALL apoc.periodic.submit('x', 'RETURN 1', 42) YIELD name RETURN name")).hasMessageContaining("must be a map");
    assertThatThrownBy(() -> rows("OPTIONAL CALL apoc.periodic.repeat('x', 'RETURN 1', 5, 42) YIELD name RETURN name")).hasMessageContaining("must be a map");
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
  }

  @Test
  void theNameAndTheStatementMustBeStrings() {
    assertThatThrownBy(() -> rows("CALL apoc.periodic.submit(1, 'RETURN 1') YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("name");
    assertThatThrownBy(() -> rows("CALL apoc.periodic.submit('x', 2) YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("statement");
    assertThatThrownBy(() -> rows("CALL apoc.periodic.submit('', 'RETURN 1') YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class).hasMessageContaining("name");
  }

  @Test
  void aStatementThatDoesNotParseIsRefusedAtTheCall() {
    assertThatThrownBy(() -> rows("CALL apoc.periodic.submit('bad', 'THIS IS NOT CYPHER') YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class);
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
  }

  @Test
  void aStatementThatChangesTheSchemaOrTheSecurityIsRefusedAsApocRefusesIt() {
    assertThatThrownBy(() -> rows("CALL apoc.periodic.submit('adm', " + ADMIN_STATEMENT + ") YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("ADMIN");
    assertThatThrownBy(() -> rows("CALL apoc.periodic.repeat('adm', " + ADMIN_STATEMENT + ", 5) YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> rows("CALL apoc.periodic.countdown('adm', " + ADMIN_STATEMENT + ", 5) YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class);
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
  }

  @Test
  void aJobThatFailsEndsAndIsListedAsDone() {
    rows("CALL apoc.periodic.submit('boom', 'UNWIND [1, 0] AS x CREATE (:PJF {v: 1 / x})') YIELD name RETURN name");
    awaitDone("boom");
    assertThat(rows("MATCH (n:PJF) RETURN count(n) AS c")).containsExactly(List.of(0L));
  }

  @Test
  void repeatRunsAgainAndAgainUntilItIsCancelled() {
    final Result job = first("CALL apoc.periodic.repeat('r1', 'CREATE (:PJT)', 1) YIELD name, delay, rate, done, cancelled RETURN name, delay, rate, done, cancelled");
    assertThat(((Number) job.getProperty("rate")).longValue()).isEqualTo(1L);
    assertThat(((Number) job.getProperty("delay")).longValue()).isZero();
    assertThat((Boolean) job.getProperty("done")).isFalse();

    awaitCount("PJT", 2);
    final Result cancelled = first("CALL apoc.periodic.cancel('r1') YIELD name, rate, done, cancelled RETURN name, rate, done, cancelled");
    assertThat((String) cancelled.getProperty("name")).isEqualTo("r1");
    assertThat((Boolean) cancelled.getProperty("cancelled")).isTrue();

    // a run that was already under way may still finish, so the count is read twice and must not move after that
    final long settled = count("PJT");
    Awaitility.await().pollDelay(Duration.ofMillis(2500)).atMost(Duration.ofSeconds(10)).until(() -> true);
    assertThat(count("PJT")).isEqualTo(settled);
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
  }

  @Test
  void aRateBelowTheMinimumIsRefused() {
    assertThatThrownBy(() -> rows("CALL apoc.periodic.repeat('r0', 'RETURN 1', 0) YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining(GlobalConfiguration.OPENCYPHER_PERIODIC_MIN_RATE_SECONDS.getKey());
    assertThatThrownBy(() -> rows("CALL apoc.periodic.repeat('r0', 'RETURN 1', -3) YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class);
    assertThatThrownBy(() -> rows("CALL apoc.periodic.countdown('c0', 'RETURN 1 AS n', 0) YIELD name RETURN name")).isInstanceOf(CommandSemanticException.class);
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
  }

  @Test
  void countdownRunsTheStatementUntilItAnswersZero() {
    GlobalConfiguration.OPENCYPHER_PERIODIC_MIN_RATE_SECONDS.setValue(0);
    rows("CREATE (:PJC {n: 3})");
    final Result job = first("CALL apoc.periodic.countdown('cd', 'MATCH (c:PJC) SET c.n = c.n - 1 RETURN c.n AS left', 0) YIELD name, delay, rate RETURN name, delay, rate");
    assertThat((String) job.getProperty("name")).isEqualTo("cd");
    assertThat(((Number) job.getProperty("delay")).longValue()).isZero();

    Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> ((Number) first("MATCH (c:PJC) RETURN c.n AS n").getProperty("n")).longValue() == 0L);
    awaitDone("cd");
    // it stopped at zero
    assertThat(((Number) first("MATCH (c:PJC) RETURN c.n AS n").getProperty("n")).longValue()).isZero();
  }

  @Test
  void cancelOfAnUnknownJobAnswersNothing() {
    assertThat(rows("CALL apoc.periodic.cancel('nobody') YIELD name RETURN name")).isEmpty();
  }

  @Test
  void theNumberOfJobsIsCappedAndFinishedJobsMakeRoom() {
    GlobalConfiguration.OPENCYPHER_PERIODIC_MAX_JOBS.setValue(2);
    rows("CALL apoc.periodic.repeat('a', 'RETURN 1', 3600) YIELD name RETURN name");
    rows("CALL apoc.periodic.repeat('b', 'RETURN 1', 3600) YIELD name RETURN name");
    assertThatThrownBy(() -> rows("CALL apoc.periodic.repeat('c', 'RETURN 1', 3600) YIELD name RETURN name")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining(GlobalConfiguration.OPENCYPHER_PERIODIC_MAX_JOBS.getKey());
    // replacing a job does not need room
    rows("CALL apoc.periodic.repeat('b', 'RETURN 2', 3600) YIELD name RETURN name");
    // a job that is done makes room
    rows("CALL apoc.periodic.cancel('a') YIELD name RETURN name");
    rows("CALL apoc.periodic.submit('once', 'RETURN 1') YIELD name RETURN name");
    awaitDone("once");
    rows("CALL apoc.periodic.submit('next', 'RETURN 1') YIELD name RETURN name");
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name ORDER BY name")).containsExactly(List.of("b"), List.of("next"));
  }

  @Test
  void theJobsOfADatabaseAreCancelledWhenItIsClosed() {
    rows("CALL apoc.periodic.repeat('closing', 'RETURN 1', 3600) YIELD name RETURN name");
    assertThat(PeriodicJobs.activeJobs(database.getDatabasePath())).isEqualTo(1);
    final String path = database.getDatabasePath();
    reopenDatabase();
    assertThat(PeriodicJobs.activeJobs(path)).isZero();
    assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
  }

  @Test
  void theCallsDeclareWhatTheStatementTheyAreGivenRuns() {
    assertThat(operationTypes("CALL apoc.periodic.submit('x', " + ADMIN_STATEMENT + ") YIELD name RETURN name")).contains(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.periodic.repeat('x', " + ADMIN_STATEMENT + ", 5) YIELD name RETURN name")).contains(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.periodic.countdown('x', " + ADMIN_STATEMENT + ", 5) YIELD name RETURN name")).contains(OperationType.ADMIN);
    assertThat(operationTypes("CALL apoc.periodic.submit('x', 'CREATE (:X)') YIELD name RETURN name")).containsExactly(OperationType.CREATE);
    assertThat(operationTypes("CALL apoc.periodic.submit('x', $s) YIELD name RETURN name")).contains(OperationType.ADMIN, OperationType.SCHEMA, OperationType.CREATE);
    assertThat(operationTypes("CALL apoc.periodic.repeat('x', $s, 5) YIELD name RETURN name")).contains(OperationType.ADMIN, OperationType.SCHEMA);
    assertThat(operationTypes("CALL apoc.periodic.countdown('x', $s, 5) YIELD name RETURN name")).contains(OperationType.ADMIN, OperationType.SCHEMA);
  }

  @Test
  void aJobRunsWithThePrivilegesOfTheUserThatSubmittedIt() {
    // without a security manager the engine asks no permission at all, whatever user is bound
    final String path = "target/databases/CypherApocPeriodicJobsPrincipal";
    final DatabaseFactory secured = new DatabaseFactory(path).setSecurity(db -> {
    });
    if (secured.exists())
      secured.open().drop();
    final Database db = secured.create();
    try {
      db.command("opencypher", "CREATE (:PJV {k: 'deny'}), (:PJV {k: 'allow'})").close();
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(db.getDatabasePath());
      context.setCurrentUser(userWithoutDelete("limited"));
      try {
        db.command("opencypher", "CALL apoc.periodic.submit('limited-job', 'MATCH (n:PJV {k: \"deny\"}) DELETE n') YIELD name RETURN name").close();
        awaitDone(db, "limited-job");
      } finally {
        context.setCurrentUser(null);
      }
      assertThat(count(db, "PJV")).as("the job was refused the delete its submitter is not allowed").isEqualTo(2L);

      db.command("opencypher", "CALL apoc.periodic.submit('open-job', 'MATCH (n:PJV {k: \"deny\"}) DELETE n') YIELD name RETURN name").close();
      awaitDone(db, "open-job");
      assertThat(count(db, "PJV")).as("the same statement, submitted by a caller with no user").isEqualTo(1L);
    } finally {
      db.drop();
      secured.close();
    }
  }

  @Test
  void aUserSeesAndCancelsOnlyItsOwnJobs() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    final SecurityDatabaseUser previous = context.getCurrentUser();
    try {
      context.setCurrentUser(userWithoutDelete("alice"));
      rows("CALL apoc.periodic.repeat('alice-job', 'RETURN 1', 3600) YIELD name RETURN name");
      context.setCurrentUser(userWithoutDelete("bob"));
      assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).isEmpty();
      assertThat(rows("CALL apoc.periodic.cancel('alice-job') YIELD name RETURN name")).isEmpty();
      assertThatThrownBy(() -> rows("CALL apoc.periodic.repeat('alice-job', 'RETURN 2', 3600) YIELD name RETURN name")).isInstanceOf(CommandExecutionException.class);
      context.setCurrentUser(userWithoutDelete("alice"));
      assertThat(rows("CALL apoc.periodic.list() YIELD name RETURN name")).containsExactly(List.of("alice-job"));
      assertThat(rows("CALL apoc.periodic.cancel('alice-job') YIELD name RETURN name")).containsExactly(List.of("alice-job"));
    } finally {
      context.setCurrentUser(previous);
    }
  }

  /** The run may have started after the user was removed, when a user of the same name was created again meanwhile. */
  @Test
  void theJobsOfARemovedUserEndWithTheRunUnderWay() {
    final RunningQueryRegistry registry = new RunningQueryRegistry();
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    final SecurityDatabaseUser previous = context.getCurrentUser();
    final AtomicInteger runs = new AtomicInteger();
    final AtomicReference<RunningQuery> running = new AtomicReference<>();
    final long removedAt;
    try (final RunningQuery ignored = registry.register(database.getName(), "alice", "http", null, null, RunningQuery.Client.NONE)) {
      context.setCurrentUser(userWithoutDelete("alice"));
      removedAt = System.nanoTime();
      PeriodicJobs.start((DatabaseInternal) database, "removed-job", 0, 1, 1, () -> {
        runs.incrementAndGet();
        final RunningQuery entry = RunningQuery.current();
        running.set(entry);
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(entry::isTerminated);
        return true;
      });
    } finally {
      context.setCurrentUser(previous);
    }
    Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> running.get() != null);
    final RunningQuery run = running.get();

    assertThat(run.isOpenedAfter(removedAt)).isTrue();
    assertThat(PeriodicJobs.cancelJobsOf(registry, "bob", removedAt)).isZero();
    assertThat(PeriodicJobs.cancelJobsOf(new RunningQueryRegistry(), "alice", removedAt)).isZero();
    assertThat(run.isTerminated()).isFalse();
    assertThat(PeriodicJobs.cancelJobsOf(registry, "alice", removedAt)).isEqualTo(1);

    assertThat(run.isUserRemoved()).isTrue();
    Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> registry.size() == 0);
    assertThat(PeriodicJobs.activeJobs(database.getDatabasePath())).isZero();
    assertThat(runs).hasValue(1);
  }

  private long count(final String label) {
    return count(database, label);
  }

  private static long count(final Database db, final String label) {
    try (final ResultSet rs = db.command("opencypher", "MATCH (n:" + label + ") RETURN count(n) AS c")) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private void awaitCount(final String label, final long atLeast) {
    Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> count(label) >= atLeast);
  }

  private void awaitDone(final String job) {
    awaitDone(database, job);
  }

  private static void awaitDone(final Database db, final String job) {
    Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> {
      try (final ResultSet rs = db.command("opencypher", "CALL apoc.periodic.list() YIELD name, done WHERE name = '" + job + "' AND done RETURN name")) {
        return rs.hasNext();
      }
    });
  }

  private Set<OperationType> operationTypes(final String query) {
    return database.getQueryEngine("opencypher").analyze(query).getOperationTypes();
  }

  private List<List<Object>> rows(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      final List<List<Object>> rows = new ArrayList<>();
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getPropertyNames().stream().map(row::getProperty).map(value -> value instanceof Integer i ? (Object) i.longValue() : value).toList());
      }
      return rows;
    }
  }

  private Result first(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return rs.next();
    }
  }

  private static SecurityDatabaseUser userWithoutDelete(final String name) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return name;
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return access != ACCESS.DELETE_RECORD;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }
}
