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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.sql.executor.ResultSet;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14925: an ExecuteCommand whose {@code TransactionContext} sets none of begin/commit/rollback and carries no transaction
 * id (empty, only a hint, only the database, or a blank id) ran with no transaction around it, so a failing SQL script kept the
 * statements before the failure. It runs like a request without the field: in the per-call transaction, all or nothing, and
 * retried on a transient conflict.
 */
class GrpcFlaglessTransactionContextIT extends BaseGrpcServerTest {
  private static final String SCRIPT = "UPDATE D14925 SET m = 100 WHERE m = 5; UPDATE D14925 SET m = m - 2;";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;
  private BeforeRecordUpdateListener                      listener;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setUp() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE D14925");
    database.command("sql", "CREATE PROPERTY D14925.m INTEGER (min 0)");
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    stub = ArcadeDbServiceGrpc.newBlockingStub(
        ClientInterceptors.intercept(channel, new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName())));
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    if (listener != null)
      getServerDatabase(0, getDatabaseName()).getEvents().unregisterListener(listener);
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void aFailingScriptWithAFlaglessContextStoresNothing() {
    final Map<String, TransactionContext> contexts = Map.of(
        "empty", TransactionContext.getDefaultInstance(),
        "read_only", TransactionContext.newBuilder().setReadOnly(true).build(),
        "timeout_ms", TransactionContext.newBuilder().setTimeoutMs(5000).build(),
        "database", TransactionContext.newBuilder().setDatabase(getDatabaseName()).build(),
        "blank id", TransactionContext.newBuilder().setTransactionId(" ").setDatabase(getDatabaseName()).build());

    // the row m = 1 fails the MIN 0 constraint of the second UPDATE
    for (final Map.Entry<String, TransactionContext> context : contexts.entrySet()) {
      reset();
      assertThatThrownBy(() -> stub.executeCommand(request(SCRIPT).setTransaction(context.getValue()).build()))
          .as(context.getKey()).isInstanceOf(StatusRuntimeException.class);
      assertThat(stored()).as("a failing script with a %s context is all or nothing", context.getKey())
          .containsExactlyInAnyOrder(5, 6, 1, 7, 8);
    }

    // the same script without the field: the reference behaviour
    reset();
    assertThatThrownBy(() -> stub.executeCommand(request(SCRIPT).build())).isInstanceOf(StatusRuntimeException.class);
    assertThat(stored()).containsExactlyInAnyOrder(5, 6, 1, 7, 8);
  }

  @Test
  void aFlaglessContextIsRetriedOnATransientConflict() {
    reset();
    final AtomicInteger conflicts = new AtomicInteger();
    listener = record -> {
      if (conflicts.getAndIncrement() == 0)
        throw new ConcurrentModificationException("simulated transient conflict (issue #14925)");
      return true;
    };
    getServerDatabase(0, getDatabaseName()).getEvents().registerListener(listener);

    stub.executeCommand(request("UPDATE D14925 SET m = m + 1").setTransaction(TransactionContext.getDefaultInstance()).build());

    assertThat(conflicts.get()).as("the first attempt conflicted and the server ran it again").isGreaterThan(1);
    assertThat(stored()).containsExactlyInAnyOrder(6, 7, 2, 8, 9);
  }

  private void reset() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.transaction(() -> {
      database.command("sql", "DELETE FROM D14925");
      for (final int m : new int[] { 5, 6, 1, 7, 8 })
        database.newVertex("D14925").set("m", m).save();
    });
  }

  private List<Integer> stored() {
    final List<Integer> values = new ArrayList<>();
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT m FROM D14925")) {
      while (rs.hasNext())
        values.add(rs.next().<Integer>getProperty("m"));
    }
    return values;
  }

  private ExecuteCommandRequest.Builder request(final String command) {
    return ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setLanguage("sqlscript").setCommand(command)
        .setCredentials(DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build());
  }
}
