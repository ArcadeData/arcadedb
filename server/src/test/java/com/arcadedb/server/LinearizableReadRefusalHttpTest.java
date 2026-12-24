/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.LeaderNotAvailableException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.ReadConsistencyNotConfirmedException;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14300: what {@code POST /api/v1/command} answers when the HA layer refuses the statement because the cluster has no quorum
 * to confirm a LINEARIZABLE read, or no leader to forward a write to. The request runs inside {@code Database.transaction} with
 * {@code arcadedb.txRetries} attempts, which runs the block again on a {@code NeedRetryException}: the refusals are therefore not
 * one, so the wait each of them already made (the quorum timeout, the wait for a leader) is made once per request and not once
 * per attempt, and they are answered 503 with a Retry-After.
 * <p>
 * The wrapper is a proxy over the real database that is also a {@link HAReplicatedDatabase} and fails every statement with the
 * exception the test arms, as {@code RaftReplicatedDatabase} does after its wait.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class LinearizableReadRefusalHttpTest extends BaseHaReadConsistencyHttpTest {
  /** How many times the handler ran the statement of the request. */
  private final    AtomicInteger              executions = new AtomicInteger();
  private volatile Supplier<RuntimeException> refusal;
  private volatile Database.READ_CONSISTENCY  requested;

  private DatabaseInternal wrap(final LocalDatabase database) {
    final DatabaseInternal wrapper = (DatabaseInternal) Proxy.newProxyInstance(getClass().getClassLoader(),
        new Class<?>[] { DatabaseInternal.class, HAReplicatedDatabase.class }, (proxy, method, args) -> {
          if (method.getDeclaringClass() == HAReplicatedDatabase.class) {
            switch (method.getName()) {
            case "setReadConsistencyContext":
              requested = (Database.READ_CONSISTENCY) args[0];
              return null;
            case "isLeader":
              return false;
            case "getCommitIndexBookmark", "getLastAppliedIndex":
              return -1L;
            default:
              return method.isDefault() ? InvocationHandler.invokeDefault(proxy, method, args) : null;
            }
          }
          final Supplier<RuntimeException> armed = refusal;
          if (armed != null && ("command".equals(method.getName()) || "query".equals(method.getName()))) {
            executions.incrementAndGet();
            throw armed.get();
          }
          try {
            return method.invoke(database, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
    // As the HA wrapper does in its constructor: the handle the server gives a request reaches the wrapper through it
    database.setWrappedDatabaseInstance(wrapper);
    return wrapper;
  }

  private void installTheHaWrapper() {
    getServer(0).setDatabaseWrapper(this::wrap);
    getServer(0).rewrapDatabases();
  }

  /** Puts the plain databases back: the wrapper unwraps whatever it finds down to the LocalDatabase. */
  @AfterEach
  void removeTheHaWrapper() {
    refusal = null;
    final ArcadeDBServer server = getServer(0);
    server.setDatabaseWrapper(db -> {
      db.setWrappedDatabaseInstance(db);
      return db;
    });
    server.rewrapDatabases();
    server.setDatabaseWrapper(null);
  }

  @Test
  void aLinearizableReadWithNoQuorumIsAnswered503AfterOneWait() throws Exception {
    installTheHaWrapper();
    refusal = () -> new ReadConsistencyNotConfirmedException(
        "A LINEARIZABLE read of database 'graph' could not be confirmed against the quorum: ReadIndex gave up after 10000ms");

    final Answer answer = command("select count(*) as total from " + VERTEX1_TYPE_NAME, CONSISTENCY, "linearizable");

    assertThat(requested).isEqualTo(Database.READ_CONSISTENCY.LINEARIZABLE);
    assertThat(answer.status).as(answer.body).isEqualTo(503);
    assertThat(answer.retryAfter).isEqualTo("1");
    assertThat(new JSONObject(answer.body).getString("exception")).isEqualTo(ReadConsistencyNotConfirmedException.class.getName());
    assertThat(executions.get()).as("the read waits for the quorum once, not once per attempt of the request's transaction")
        .isEqualTo(1);
  }

  @Test
  void aWriteForwardedWithNoLeaderIsAnswered503AfterOneWait() throws Exception {
    installTheHaWrapper();
    refusal = () -> new LeaderNotAvailableException(
        "Cannot forward command to leader: leader HTTP address is not available (no leader elected within 20000ms)");

    final Answer answer = command("insert into " + VERTEX1_TYPE_NAME + " set id = 14300");

    assertThat(answer.status).as(answer.body).isEqualTo(503);
    assertThat(answer.retryAfter).isEqualTo("1");
    assertThat(new JSONObject(answer.body).getString("exception")).isEqualTo(LeaderNotAvailableException.class.getName());
    assertThat(executions.get()).as("the write waits for a leader once, not once per attempt of the request's transaction")
        .isEqualTo(1);
  }

  /** The control: the transaction of the request does run a statement again when it is refused as a NeedRetryException. */
  @Test
  void aNeedRetryExceptionIsRetriedInPlaceByTheTransactionOfTheRequest() throws Exception {
    installTheHaWrapper();
    refusal = () -> new NeedRetryException("conflict");

    final Answer answer = command("select count(*) as total from " + VERTEX1_TYPE_NAME, CONSISTENCY, "linearizable");

    assertThat(answer.status).as(answer.body).isEqualTo(503);
    assertThat(executions.get()).as("which is why the two refusals above are not NeedRetryExceptions").isGreaterThan(1);
  }

  private record Answer(int status, String retryAfter, String body) {
  }

  private Answer command(final String sql, final String... headers) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName()))
        .toURL().openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
      connection.setRequestProperty("Content-Type", "application/json");
      for (int i = 0; i < headers.length; i += 2)
        connection.setRequestProperty(headers[i], headers[i + 1]);
      connection.setDoOutput(true);
      try (final OutputStream out = connection.getOutputStream()) {
        out.write(new JSONObject().put("language", "sql").put("command", sql).toString().getBytes(StandardCharsets.UTF_8));
      }
      final int status = connection.getResponseCode();
      final String body;
      try (final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
        body = in != null ? new String(in.readAllBytes(), StandardCharsets.UTF_8) : "";
      }
      return new Answer(status, connection.getHeaderField("Retry-After"), body);
    } finally {
      connection.disconnect();
    }
  }
}
