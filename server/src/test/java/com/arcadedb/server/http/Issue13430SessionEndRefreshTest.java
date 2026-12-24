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
package com.arcadedb.server.http;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Issue #13430: a TIMESERIES sample written in an HTTP session stays stored when the session's transaction is rolled back (#7410),
 * and the continuous aggregates over the type are owed a refresh whichever way the transaction ends (#10687). The ends of a
 * session that no request of the session performs - the idle timeout, {@code terminate transaction}, a change of its user, the
 * server stopping - roll back on a thread that never carried the transaction and dropped the refresh, and so did a statement of
 * the session asked to stop: the aggregate disagreed with its defining query until a later write of its source.
 * <p>
 * One case per ending, each comparing the aggregate with its defining query. The refresh runs in the background, so the
 * comparison waits for it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13430SessionEndRefreshTest extends BaseGraphServerTest {
  private static final String TYPE        = "X13430";
  private static final String AGGREGATE   = "agg13430";
  private static final String DEFINITION  =
      "SELECT h, ts.timeBucket('1m', ts) AS b, count(*) AS c, sum(v) AS s FROM " + TYPE + " GROUP BY h, b";
  private static final String OWNER       = "owner13430";
  private static final String PASSWORD    = "pwd13430-secret";
  private static final String LONG_CYPHER =
      "UNWIND range(1, 10000) AS i UNWIND range(1, 10000) AS j RETURN sum(sin(toFloat(i * j))) AS total";

  private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();

  /** The one bucket of the aggregate: every sample of the tests has the same tag and falls in the same minute. */
  private record Totals(long count, double sum) {
  }

  private static final Totals BEFORE = new Totals(1, 1.0);
  private static final Totals AFTER  = new Totals(2, 11.0);

  @FunctionalInterface
  private interface Work {
    void run() throws Exception;
  }

  @BeforeEach
  void createSourceAndAggregate() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE TIMESERIES TYPE " + TYPE + " TIMESTAMP ts TAGS (h STRING) FIELDS (v DOUBLE) SHARDS 1");
    database.command("sql", insertSample(1000, 1.0));
    database.command("sql", "CREATE CONTINUOUS AGGREGATE " + AGGREGATE + " AS " + DEFINITION);
    assertThat(aggregateTotals()).isEqualTo(BEFORE);
  }

  @AfterEach
  void dropOwner() {
    final ServerSecurity security = getServer(0).getSecurity();
    if (security.getUser(OWNER) != null)
      security.dropUser(OWNER);
  }

  /** The issue's repro: a client begins a session, inserts a sample and goes away. The session times out on the timer thread. */
  @Test
  void aSessionExpiredByTheIdleTimeoutRefreshesTheAggregate() throws Exception {
    // a manager of its own, with a timeout the test can wait out: its timer expires the session as the server's does
    final HttpSessionManager manager = new HttpSessionManager(300);
    try {
      final ServerSecurityUser user = rootUser();
      final HttpSession session = beginSession(manager, user);
      onWorker("issue13430-insert", () -> request(session, user, () -> database().command("sql", insertSample(2000, 10.0))));
      assertThat(aggregateTotals()).as("the refresh waits for the end of the transaction").isEqualTo(BEFORE);

      await().atMost(30, TimeUnit.SECONDS).until(() -> !manager.isSessionRegistered(session.id));

      assertThat(session.transaction.isActive()).isFalse();
      assertThat(definingQueryTotals()).isEqualTo(AFTER);
      awaitAggregate("the idle timeout");
      await().atMost(30, TimeUnit.SECONDS).until(() -> !manager.hasSessionOnDatabase(getDatabaseName()));
    } finally {
      manager.close();
    }
  }

  /**
   * Until the refresh has run, the database of the expired session still counts as one a session is open on: the session is
   * unregistered and the refresh has not begun its transaction yet, so nothing else would keep a server closing idle databases
   * from closing it under the refresh.
   */
  @Test
  void theDatabaseOfAnExpiredSessionStaysInUseUntilTheRefreshHasRun() throws Exception {
    final HttpSessionManager manager = new HttpSessionManager(300);
    final CountDownLatch release = new CountDownLatch(1);
    try {
      // keeps the background thread of the database busy, so the refresh queues behind it
      final CountDownLatch busy = new CountDownLatch(1);
      assertThat(database().getSchema().getEmbedded().runOwedInBackground(() -> {
        busy.countDown();
        try {
          release.await(60, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }, null)).isTrue();
      assertThat(busy.await(30, TimeUnit.SECONDS)).isTrue();

      final ServerSecurityUser user = rootUser();
      final HttpSession session = beginSession(manager, user);
      onWorker("issue13430-insert", () -> request(session, user, () -> database().command("sql", insertSample(2000, 10.0))));

      await().atMost(30, TimeUnit.SECONDS).until(() -> !manager.isSessionRegistered(session.id));

      assertThat(aggregateTotals()).as("the refresh is queued").isEqualTo(BEFORE);
      assertThat(manager.hasSessionOnDatabase(getDatabaseName())).as("the refresh owed keeps the database in use").isTrue();
      assertThat(manager.getSessionDatabaseNames()).contains(getDatabaseName());

      release.countDown();
      awaitAggregate("the idle timeout");
      await().atMost(30, TimeUnit.SECONDS).until(() -> !manager.hasSessionOnDatabase(getDatabaseName()));
      assertThat(manager.getSessionDatabaseNames()).doesNotContain(getDatabaseName());
    } finally {
      release.countDown();
      manager.close();
    }
  }

  /**
   * {@code terminate transaction}: the session is rolled back by the worker of the administrator's request. Requests sent one after
   * the other are served by the worker released last, so a statement of another session is kept running on the {@code INSERT}'s
   * worker while the administrator's request is sent, which makes it run on another one, as it does on a busy server.
   */
  @Test
  void aSessionEndedByTerminateTransactionRefreshesTheAggregate() throws Exception {
    final String sessionId = begin("root", DEFAULT_PASSWORD_FOR_TESTS);
    final String busyId = begin("root", DEFAULT_PASSWORD_FOR_TESTS);
    insertInSession("root", DEFAULT_PASSWORD_FOR_TESTS, sessionId);

    final CompletableFuture<HttpResponse<String>> sleeping = http.sendAsync(
        request("root", DEFAULT_PASSWORD_FOR_TESTS, "/command/" + getDatabaseName(), busyId,
            new JSONObject().put("language", "sql").put("command", "SLEEP 1000").toString()), HttpResponse.BodyHandlers.ofString());
    final HttpSession busy = sessions().getSessionById(rootUser(), busyId);
    await().atMost(10, TimeUnit.SECONDS).until(busy::isBusy);

    final HttpResponse<String> terminated = send("root", DEFAULT_PASSWORD_FOR_TESTS, "/server", null,
        new JSONObject().put("command", "terminate transaction " + sessionId).toString());
    assertThat(terminated.statusCode()).as(terminated.body()).isEqualTo(200);
    assertThat(terminated.body()).contains("terminated");

    assertThat(sleeping.get(30, TimeUnit.SECONDS).statusCode()).isEqualTo(200);
    assertThat(send("root", DEFAULT_PASSWORD_FOR_TESTS, "/rollback/" + getDatabaseName(), busyId, null).statusCode()).isEqualTo(204);

    assertThat(sessions().isSessionRegistered(sessionId)).isFalse();
    assertThat(definingQueryTotals()).isEqualTo(AFTER);
    awaitAggregate("terminate transaction");
  }

  /** The sessions of a dropped user are rolled back by the thread that drops it. The refresh does not run as that user. */
  @Test
  void theSessionOfADroppedUserRefreshesTheAggregate() throws Exception {
    createOwner();
    final String sessionId = begin(OWNER, PASSWORD);
    insertInSession(OWNER, PASSWORD, sessionId);

    assertThat(getServer(0).getSecurity().dropUser(OWNER)).isTrue();

    assertThat(sessions().isSessionRegistered(sessionId)).isFalse();
    assertThat(definingQueryTotals()).isEqualTo(AFTER);
    awaitAggregate("the drop of its user");
  }

  /** So are the sessions of a user whose password is changed. */
  @Test
  void theSessionOfAUserWhosePasswordChangedRefreshesTheAggregate() throws Exception {
    createOwner();
    final String sessionId = begin(OWNER, PASSWORD);
    insertInSession(OWNER, PASSWORD, sessionId);

    getServer(0).getSecurity().setUserPassword(OWNER, PASSWORD + "-changed");

    assertThat(sessions().isSessionRegistered(sessionId)).isFalse();
    assertThat(definingQueryTotals()).isEqualTo(AFTER);
    awaitAggregate("the change of its user's password");
  }

  /**
   * The server stopping: the sessions are ended by the stopping thread, right before the databases close, so the refresh runs
   * there and is over when the close of the sessions returns. Nothing in the background would get to it in time.
   */
  @Test
  void aSessionEndedByTheServerStoppingRefreshesTheAggregateBeforeTheDatabasesClose() throws Exception {
    final HttpSessionManager manager = new HttpSessionManager(600_000);
    final ServerSecurityUser user = rootUser();
    final HttpSession session = beginSession(manager, user);
    onWorker("issue13430-insert", () -> request(session, user, () -> database().command("sql", insertSample(2000, 10.0))));
    assertThat(aggregateTotals()).isEqualTo(BEFORE);

    // what HttpServer.stopService() does with the server's own manager
    manager.close();

    assertThat(session.transaction.isActive()).isFalse();
    assertThat(definingQueryTotals()).isEqualTo(AFTER);
    assertThat(aggregateTotals()).as("refreshed by the time the sessions are closed").isEqualTo(AFTER);
  }

  /**
   * A statement of the session asked to stop: its failure rolls the session's transaction back on its worker while the statement
   * is still the current one of the thread, and the commit of the refresh was refused as the commit of a terminated statement.
   */
  @Test
  void aSessionWhoseStatementIsTerminatedRefreshesTheAggregate() throws Exception {
    final String sessionId = begin("root", DEFAULT_PASSWORD_FOR_TESTS);
    insertInSession("root", DEFAULT_PASSWORD_FOR_TESTS, sessionId);

    final CompletableFuture<HttpResponse<String>> running = http.sendAsync(
        request("root", DEFAULT_PASSWORD_FOR_TESTS, "/command/" + getDatabaseName(), sessionId,
            new JSONObject().put("language", "cypher").put("command", LONG_CYPHER).toString()), HttpResponse.BodyHandlers.ofString());
    awaitRunning().terminate("root");

    final HttpResponse<String> answer = running.get(60, TimeUnit.SECONDS);
    assertThat(answer.statusCode()).as(answer.body()).isNotEqualTo(200);

    assertThat(definingQueryTotals()).isEqualTo(AFTER);
    awaitAggregate("the termination of its statement");

    // the session may be gone already, ended by the terminated statement on its way out
    send("root", DEFAULT_PASSWORD_FOR_TESTS, "/rollback/" + getDatabaseName(), sessionId, null);
    await().atMost(30, TimeUnit.SECONDS).until(() -> !sessions().isSessionRegistered(sessionId));
  }

  private void awaitAggregate(final String ending) {
    await().atMost(30, TimeUnit.SECONDS).untilAsserted(
        () -> assertThat(aggregateTotals()).as("the aggregate after %s ended the session", ending).isEqualTo(AFTER));
  }

  private RunningQuery awaitRunning() {
    final AtomicReference<RunningQuery> found = new AtomicReference<>();
    await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(20)).until(() -> {
      for (final RunningQuery q : getServer(0).getRunningQueries().getRunning())
        if (LONG_CYPHER.equals(q.getText())) {
          found.set(q);
          return true;
        }
      return false;
    });
    return found.get();
  }

  private void createOwner() {
    final ServerSecurity security = getServer(0).getSecurity();
    security.createUser(new JSONObject().put("name", OWNER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray(new String[] { "admin" }))));
  }

  /** What {@code POST /begin} does, on a worker thread of its own, with the session registered in {@code manager}. */
  private HttpSession beginSession(final HttpSessionManager manager, final ServerSecurityUser user) throws Exception {
    final AtomicReference<HttpSession> session = new AtomicReference<>();
    onWorker("issue13430-begin", () -> {
      final DatabaseInternal database = database();
      DatabaseContext.INSTANCE.init(database);
      try {
        database.begin();
        final TransactionContext tx = database.getTransaction();
        tx.setClientManaged(true);
        session.set(manager.createSession(user, tx));
        tx.setRequester(session.get().id);
      } finally {
        DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
      }
    });
    return session.get();
  }

  /** One request of the session: its transaction bound to the current worker, the work run under the session. */
  private void request(final HttpSession session, final ServerSecurityUser user, final Callable<?> work) throws Exception {
    final DatabaseInternal database = database();
    DatabaseContext.INSTANCE.init(database, session.transaction);
    try {
      session.execute(user, work, true, false, true);
    } finally {
      DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
    }
  }

  private static void onWorker(final String name, final Work work) throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread worker = new Thread(() -> {
      try {
        work.run();
      } catch (final Throwable e) {
        failure.set(e);
      }
    }, name);
    worker.start();
    worker.join();
    if (failure.get() instanceof Exception e)
      throw e;
    if (failure.get() instanceof Error e)
      throw e;
  }

  private Totals aggregateTotals() {
    return totals("SELECT c, s FROM " + AGGREGATE);
  }

  private Totals definingQueryTotals() {
    return totals(DEFINITION);
  }

  private Totals totals(final String query) {
    try (final ResultSet rs = database().query("sql", query)) {
      assertThat(rs.hasNext()).as(query).isTrue();
      final Result row = rs.next();
      assertThat(rs.hasNext()).as("one bucket: %s", query).isFalse();
      return new Totals(((Number) row.getProperty("c")).longValue(), ((Number) row.getProperty("s")).doubleValue());
    }
  }

  private static String insertSample(final long ts, final double value) {
    return "INSERT INTO " + TYPE + " SET ts = " + ts + ", h = 'a', v = " + value;
  }

  private DatabaseInternal database() {
    return (DatabaseInternal) getServerDatabase(0, getDatabaseName());
  }

  private HttpSessionManager sessions() {
    return getServer(0).getHttpServer().getSessionManager();
  }

  private ServerSecurityUser rootUser() {
    return getServer(0).getSecurity().getUser("root");
  }

  private String begin(final String user, final String password) throws Exception {
    final HttpResponse<String> begun = send(user, password, "/begin/" + getDatabaseName(), null, "");
    assertThat(begun.statusCode()).as(begun.body()).isEqualTo(204);
    final String sessionId = begun.headers().firstValue(HttpSessionManager.ARCADEDB_SESSION_ID).orElse(null);
    assertThat(sessionId).isNotBlank();
    return sessionId;
  }

  private void insertInSession(final String user, final String password, final String sessionId) throws Exception {
    final HttpResponse<String> inserted = send(user, password, "/command/" + getDatabaseName(), sessionId,
        new JSONObject().put("language", "sql").put("command", insertSample(2000, 10.0)).toString());
    assertThat(inserted.statusCode()).as(inserted.body()).isEqualTo(200);
    assertThat(aggregateTotals()).as("the refresh waits for the end of the transaction").isEqualTo(BEFORE);
  }

  private HttpResponse<String> send(final String user, final String password, final String path, final String sessionId,
      final String body) throws Exception {
    return http.send(request(user, password, path, sessionId, body), HttpResponse.BodyHandlers.ofString());
  }

  private HttpRequest request(final String user, final String password, final String path, final String sessionId,
      final String body) {
    final HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1" + path)))
        .timeout(Duration.ofSeconds(60))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8)));
    if (sessionId != null)
      builder.header(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
    if (body != null && !body.isEmpty())
      builder.header("Content-Type", "application/json");
    builder.POST(body != null ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody());
    return builder.build();
  }
}
