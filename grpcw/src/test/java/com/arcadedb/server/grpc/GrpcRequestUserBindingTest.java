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
package com.arcadedb.server.grpc;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.DatabaseIdleCloser;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.FakeServerSecurity;
import com.arcadedb.server.security.ServerSecurity;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The user of a gRPC request is resolved once, when its credentials are validated, and that same user is applied to every thread
 * that runs its statements: the call's own thread, and the thread of a client transaction.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcRequestUserBindingTest extends BaseGraphServerTest {
  private static final String USER           = "grpcbindinguser";
  private static final String PASSWORD       = "grpcbindinguser-pwd";
  private static final String GROUP          = "grpcBindingReader";
  private static final String GRANTED_TYPE   = "GrpcBindingGranted";
  private static final String UNGRANTED_TYPE = "GrpcBindingUngranted";

  private ArcadeDbGrpcService service;

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    // The test drives the idle check itself
    config.setValue(GlobalConfiguration.SERVER_DATABASE_IDLE_CHECK_INTERVAL, TimeUnit.HOURS.toMillis(1));
  }

  @BeforeEach
  void createTypesAndUser() {
    final ArcadeDBServer server = getServer(0);
    server.getDatabaseForOperator(getDatabaseName()).command("sqlscript", """
        CREATE DOCUMENT TYPE %s IF NOT EXISTS;
        CREATE DOCUMENT TYPE %s IF NOT EXISTS;
        INSERT INTO %s SET v = 1;
        INSERT INTO %s SET v = 2;
        """.formatted(GRANTED_TYPE, UNGRANTED_TYPE, GRANTED_TYPE, UNGRANTED_TYPE));

    server.getSecurity().saveGroup(getDatabaseName(), GROUP, new JSONObject().put("access", new JSONArray()).put("types",
        new JSONObject().put("*", new JSONObject().put("access", new JSONArray()))
            .put(GRANTED_TYPE, new JSONObject().put("access", new JSONArray().put("readRecord")))));
    createUser();

    service = new ArcadeDbGrpcService(getDatabaseName(), server, 0L, 0L, 0L);
  }

  @AfterEach
  void removeUserAndReopen() {
    if (service != null)
      service.close();

    final ArcadeDBServer server = getServer(0);
    if (server != null && server.isStarted()) {
      server.getConfiguration().setValue(GlobalConfiguration.SERVER_DATABASE_IDLE_TIMEOUT, 0L);
      server.getDatabaseForOperator(getDatabaseName());
      final ServerSecurity security = server.getSecurity();
      if (security.existsUser(USER))
        security.dropUser(USER);
      security.deleteGroup(getDatabaseName(), GROUP);
    }
  }

  @Test
  void aQueryRunsAsTheUserItsCredentialsWereValidatedAs() throws Exception {
    final Outcome<ExecuteQueryResponse> before = new Outcome<>();
    onOwnThread(() -> service.executeQuery(select(UNGRANTED_TYPE, null), before));
    assertRefusedOnType(before, UNGRANTED_TYPE);

    final Outcome<ExecuteQueryResponse> granted = new Outcome<>();
    acrossAUsersListChange(() -> service.executeQuery(select(GRANTED_TYPE, null), granted));
    assertThat(granted.failure).isNull();
    assertThat(granted.value.getResults(0).getRecordsCount()).isEqualTo(1);

    createUser();
    final Outcome<ExecuteQueryResponse> ungranted = new Outcome<>();
    acrossAUsersListChange(() -> service.executeQuery(select(UNGRANTED_TYPE, null), ungranted));
    assertRefusedOnType(ungranted, UNGRANTED_TYPE);
  }

  @Test
  void aQueryAuthenticatedByTheInterceptorRunsAsThatUser() throws Exception {
    // What GrpcAuthInterceptor leaves on the call after it checked the credentials sent as headers
    final Context authenticated = Context.current().withValue(GrpcAuthInterceptor.USER_CONTEXT_KEY, USER);

    final Outcome<ExecuteQueryResponse> ungranted = new Outcome<>();
    acrossAUsersListChange(authenticated.wrap(() -> service.executeQuery(select(UNGRANTED_TYPE, null), ungranted)));
    assertRefusedOnType(ungranted, UNGRANTED_TYPE);
  }

  @Test
  void aTransactionRunsAsTheUserThatBeganIt() throws Exception {
    final Outcome<BeginTransactionResponse> begun = new Outcome<>();
    acrossAUsersListChange(() -> service.beginTransaction(
        BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).build(), begun));

    // A refused begin is a correct answer too: what a transaction must never do is run as anyone but the user that began it
    if (begun.failure != null) {
      assertThat(Status.fromThrowable(begun.failure).getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
      return;
    }

    createUser();

    final Outcome<ExecuteQueryResponse> ungranted = new Outcome<>();
    onOwnThread(() -> service.executeQuery(select(UNGRANTED_TYPE, begun.value.getTransactionId()), ungranted));
    assertRefusedOnType(ungranted, UNGRANTED_TYPE);
  }

  @Test
  void aCredentialAnsweredWithNoUserIsRefused() throws Exception {
    final FakeServerSecurity security = FakeServerSecurity.create();
    security.returns("getUsers", Set.of(USER)).returns("authenticate", null);
    final ArcadeDbGrpcService onFakeServer = new ArcadeDbGrpcService(getDatabaseName(),
        FakeArcadeDBServer.create().online().security(security), 0L, 0L, 0L);
    try {
      final Outcome<ExecuteQueryResponse> outcome = new Outcome<>();
      onOwnThread(() -> onFakeServer.executeQuery(select(GRANTED_TYPE, null), outcome));

      assertThat(outcome.value).isNull();
      assertThat(Status.fromThrowable(outcome.failure).getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
    } finally {
      onFakeServer.close();
    }
  }

  /** Runs the request on a database it has to reopen, and changes the users list before the request goes on. */
  private void acrossAUsersListChange(final Runnable request) throws Exception {
    assertThat(closeIdle()).isEqualTo(1);

    final ArcadeDBServer server = getServer(0);
    final Thread caller = new Thread(request, "grpc-request-user-binding");
    final long testThreadId = Thread.currentThread().threadId();
    synchronized (server.getDatabasesLock()) {
      caller.start();
      await().atMost(30, TimeUnit.SECONDS).until(() -> !caller.isAlive() || isBlockedBy(caller, testThreadId));
      assertThat(caller.isAlive()).as("the request waits to open the database").isTrue();
      assertThat(server.getSecurity().dropUser(USER)).isTrue();
    }
    caller.join(30_000);
    assertThat(caller.isAlive()).isFalse();
  }

  private static boolean isBlockedBy(final Thread thread, final long ownerId) {
    final ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
    return info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == ownerId;
  }

  /** The service binds the user on the calling thread, so each request gets a thread of its own, as under gRPC's pool. */
  private static void onOwnThread(final Runnable request) throws InterruptedException {
    final Thread caller = new Thread(request, "grpc-request-user-binding");
    caller.start();
    caller.join(30_000);
    assertThat(caller.isAlive()).isFalse();
  }

  private int closeIdle() throws InterruptedException {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_DATABASE_IDLE_TIMEOUT, 1L);
    final DatabaseIdleCloser closer = getServer(0).getDatabaseIdleCloser();
    int closed = closer.check();
    for (int attempt = 0; attempt < 100 && closed == 0; attempt++) {
      Thread.sleep(20);
      closed += closer.check();
    }
    return closed;
  }

  private void createUser() {
    final ServerSecurity security = getServer(0).getSecurity();
    if (security.existsUser(USER))
      security.dropUser(USER);
    security.createUser(new JSONObject().put("name", USER).put("password", security.encodePassword(PASSWORD))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(GROUP))));
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername(USER).setPassword(PASSWORD).build();
  }

  private ExecuteQueryRequest select(final String typeName, final String transactionId) {
    final ExecuteQueryRequest.Builder request = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).setQuery("SELECT v FROM " + typeName);
    if (transactionId != null)
      request.setTransaction(TransactionContext.newBuilder().setTransactionId(transactionId).build());
    return request.build();
  }

  private static void assertRefusedOnType(final Outcome<?> outcome, final String typeName) {
    assertThat(outcome.value).isNull();
    assertThat(outcome.failure).isNotNull();
    assertThat(Status.fromThrowable(outcome.failure).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
    assertThat(outcome.failure.getMessage()).contains("not allowed to read records on type '" + typeName + "'");
  }

  /** What a unary call answered: its response, or the failure it ended with. */
  private static final class Outcome<T> implements StreamObserver<T> {
    private volatile T         value;
    private volatile Throwable failure;

    @Override
    public void onNext(final T response) {
      value = response;
    }

    @Override
    public void onError(final Throwable error) {
      failure = error;
    }

    @Override
    public void onCompleted() {
      // The response or the failure is all the tests look at
    }
  }
}
