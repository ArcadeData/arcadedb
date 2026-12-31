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
package com.arcadedb.remote;

import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.network.BoundedHttpExchange;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16002: whether an interrupt stopped a call of the remote client depended on how fast the server answered, because only
 * the wait for the answer looked at it. An interrupted thread now sends no request, except the rollback that releases the
 * transaction it leaves behind, and every call reports the interrupt with the flag still set.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class RemoteInterruptedThreadTest {
  private static final long DEADLINE_MS = 30_000L;

  /** The operation of every request that reached the server: {@code begin}, {@code command}, {@code rollback}, ... */
  private final    List<String>   requests = new CopyOnWriteArrayList<>();
  /** The operation whose handler interrupts {@link #client} and holds the answer back until the test ends. */
  private volatile String         interruptedBy;
  private final    CountDownLatch testEnded = new CountDownLatch(1);
  private          Thread         client;
  private          HttpServer     http;
  private          RemoteDatabase database;

  @BeforeEach
  void startServer() throws IOException {
    client = Thread.currentThread();
    http = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    http.createContext("/api/v1/", this::handle);
    http.start();
    database = new RemoteDatabase("127.0.0.1", http.getAddress().getPort(), "db", "root", "test");
    requests.clear();
  }

  @AfterEach
  void stopServer() {
    Thread.interrupted();
    testEnded.countDown();
    database.close();
    http.stop(0);
  }

  @Test
  void anInterruptedThreadSendsNothing() {
    try (final HttpClient httpClient = HttpClient.newHttpClient()) {
      final HttpRequest request = HttpRequest.newBuilder(
          URI.create("http://127.0.0.1:" + http.getAddress().getPort() + "/api/v1/ready")).build();

      Thread.currentThread().interrupt();
      assertThatThrownBy(() -> BoundedHttpExchange.send(httpClient, request, HttpResponse.BodyHandlers.ofString(), DEADLINE_MS))
          .isInstanceOf(InterruptedException.class).hasMessageContaining("before sending");

      Thread.currentThread().interrupt();
      assertThatThrownBy(
          () -> BoundedHttpExchange.sendWhileProgressing(httpClient, request, HttpResponse.BodyHandlers.ofString(), DEADLINE_MS,
              () -> 0L, null)).isInstanceOf(InterruptedException.class).hasMessageContaining("before sending");
    }
    // THE CLIENT IS CLOSED: NOTHING IS STILL ON ITS WAY
    assertThat(requests).isEmpty();
  }

  @Test
  void everyCallOfAnInterruptedThreadIsRefusedWithTheFlagStillSet() {
    assertInterrupted(() -> database.command("sql", "INSERT INTO Person"), RemoteException.class);
    assertInterrupted(() -> database.getProgress(), RemoteException.class);
    assertInterrupted(() -> database.sendBatch("{}", Map.of(), null), DatabaseOperationException.class);
    assertInterrupted(() -> database.begin(), TransactionException.class);

    assertThat(database.isTransactionActive()).isFalse();
    assertThat(requestsOnceClosed()).isEmpty();
  }

  /** The session would otherwise hold its locks on the server until its timeout: this client forgets it either way. */
  @Test
  void anInterruptedThreadStillRollsBack() {
    database.begin();

    Thread.currentThread().interrupt();
    database.rollback();

    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    assertThat(database.isTransactionActive()).isFalse();
    assertThat(requestsOnceClosed()).containsExactly("begin", "rollback");
  }

  @Test
  void anInterruptedCommitIsNotSentAndReleasesTheSession() {
    database.begin();
    final MutableDocument record = createdRecord();

    assertInterrupted(() -> database.commit(), TransactionException.class);

    assertThat(database.isTransactionActive()).isFalse();
    assertThat(record.getIdentity()).as("the commit was never sent, so the record was not stored").isNull();
    assertThat(requestsOnceClosed()).containsExactly("begin", "rollback");
  }

  @Test
  void aBlockInterruptedHalfwayIsRolledBackAndNotRetried() {
    assertThatThrownBy(() -> database.transaction(() -> {
      Thread.currentThread().interrupt();
      database.command("sql", "INSERT INTO Person");
    }, false, 3)).isInstanceOf(RemoteException.class);

    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    assertThat(requestsOnceClosed()).containsExactly("begin", "rollback");
  }

  /** The commit is on the wire: it may have been applied, so nothing is undone, and the flag is not lost. */
  @Test
  void aCommitInterruptedWhileItWaitsKeepsTheFlagAndTheIdentities() {
    database.begin();
    final MutableDocument record = createdRecord();
    interruptedBy = "commit";

    assertThatThrownBy(() -> database.commit()).isInstanceOf(TransactionException.class)
        .hasCauseInstanceOf(InterruptedException.class);

    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    assertThat(record.getIdentity()).isNotNull();
    assertThat(requests).containsExactly("begin", "commit");
  }

  @Test
  void aBeginInterruptedWhileItWaitsKeepsTheFlag() {
    interruptedBy = "begin";

    assertThatThrownBy(() -> database.begin()).isInstanceOf(TransactionException.class)
        .hasCauseInstanceOf(InterruptedException.class);

    assertThat(Thread.currentThread().isInterrupted()).isTrue();
  }

  @Test
  void aRollbackInterruptedWhileItWaitsKeepsTheFlag() {
    database.begin();
    interruptedBy = "rollback";

    assertThatThrownBy(() -> database.rollback()).isInstanceOf(TransactionException.class)
        .hasCauseInstanceOf(InterruptedException.class);

    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    assertThat(database.isTransactionActive()).isFalse();
  }

  /** Runs {@code call} on an interrupted thread, and leaves the thread not interrupted. */
  private static void assertInterrupted(final ThrowingCallable call, final Class<? extends Exception> expected) {
    Thread.currentThread().interrupt();
    assertThatThrownBy(call).isInstanceOf(expected).hasRootCauseInstanceOf(InterruptedException.class);
    assertThat(Thread.interrupted()).as("the interrupt flag is still set").isTrue();
  }

  /** Closing the client waits for what it still has in flight, so a request sent and then abandoned is counted too. */
  private List<String> requestsOnceClosed() {
    Thread.interrupted();
    database.close();
    return requests;
  }

  private MutableDocument createdRecord() {
    final MutableDocument record = new MutableDocument(null, null, null) {
    };
    record.setIdentity(new RID(3, 7));
    database.trackCreatedRecord(record);
    return record;
  }

  private void handle(final HttpExchange exchange) throws IOException {
    final String operation = exchange.getRequestURI().getPath().substring("/api/v1/".length()).split("/")[0];
    requests.add(operation);

    if (operation.equals(interruptedBy)) {
      client.interrupt();
      try {
        testEnded.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      exchange.close();
      return;
    }

    if ("begin".equals(operation))
      exchange.getResponseHeaders().add(RemoteDatabase.ARCADEDB_SESSION_ID, "AS-1");

    if ("begin".equals(operation) || "commit".equals(operation) || "rollback".equals(operation))
      exchange.sendResponseHeaders(204, -1);
    else {
      final byte[] body = "{\"result\":[]}".getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(200, body.length);
      exchange.getResponseBody().write(body);
    }
    exchange.close();
  }
}
