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
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthGrpc;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the gRPC endpoint writes in the server log about a call it refuses: one record, with the names the request carries on
 * one line and abbreviated.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class GrpcCallLogRecordIT extends BaseGrpcServerTest {
  /** A name of two lines, longer than what a log record shows. */
  private static final String LONG_NAME = "first line\r\nsecond line " + "n".repeat(20_000);
  /** The most characters one record takes here: the abbreviated name, and the words around it. */
  private static final int    MAX_RECORD = 1_500;

  private record Entry(Object requester, Level level, String message, String trace) {
  }

  private final List<Entry> entries = new CopyOnWriteArrayList<>();
  private       Logger      original;
  private       ManagedChannel channel;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setUp() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5,
          final Object arg6, final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11,
          final Object arg12, final Object arg13, final Object arg14, final Object arg15, final Object arg16,
          final Object arg17) {
        record(requester, level, message, exception,
            new Object[] { arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15, arg16,
                arg17 });
        original.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10,
            arg11, arg12, arg13, arg14, arg15, arg16, arg17);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception,
          final String context, final Object... args) {
        record(requester, level, message, exception, args);
        original.log(requester, level, message, exception, context, args);
      }

      @Override
      public void flush() {
        original.flush();
      }

      private void record(final Object requester, final Level level, final String message, final Throwable exception,
          final Object[] args) {
        if (!(requester instanceof GrpcLoggingInterceptor || requester instanceof GrpcAuthInterceptor))
          return;
        String trace = "";
        if (exception != null) {
          final StringWriter writer = new StringWriter();
          exception.printStackTrace(new PrintWriter(writer, true));
          trace = writer.toString();
        }
        entries.add(new Entry(requester, level, args == null || args.length == 0 ? message : String.format(message, args), trace));
      }
    });
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    LogManager.instance().setLogger(original);
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void aHealthCheckOfAnUnknownNameIsRecordedAtFineOnOneShortLine() {
    assertThatThrownBy(() -> HealthGrpc.newBlockingStub(channel)
        .check(HealthCheckRequest.newBuilder().setService(LONG_NAME).build()))
        .isInstanceOfSatisfying(StatusRuntimeException.class,
            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));

    final Entry entry = single("gRPC call failed: grpc.health.v1.Health/Check");
    assertThat(entry.level()).isEqualTo(Level.FINE);
    assertThat(entry.message()).contains("NOT_FOUND").contains("unknown service first line  second line nnn");
    assertOneShortLine(entry);
  }

  @Test
  void aFailedCallThatRepeatsTheRequestIsRecordedAsAWarningOnOneShortLine() {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub = ArcadeDbServiceGrpc.newBlockingStub(
        ClientInterceptors.intercept(channel, new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName())));

    assertThatThrownBy(() -> stub.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(LONG_NAME)
        .setCredentials(DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build())
        .setQuery("SELECT 1").build())).isInstanceOf(StatusRuntimeException.class);

    final Entry entry = single("gRPC call failed: com.arcadedb.grpc.ArcadeDbService/ExecuteQuery");
    assertThat(entry.level()).isEqualTo(Level.WARNING);
    assertThat(entry.message()).contains("first line  second line nnn");
    assertOneShortLine(entry);
    // The trace of the cause is kept, and the name is as short there as it is in the record
    assertThat(entry.trace()).doesNotContain("n".repeat(MAX_RECORD)).doesNotContain("first line\r\nsecond line");
  }

  @Test
  void aRefusedAdminCallRecordsTheUserNameOnOneShortLine() {
    assertThatThrownBy(() -> ArcadeDbAdminServiceGrpc.newBlockingStub(channel).listDatabases(ListDatabasesRequest.newBuilder()
        .setCredentials(DatabaseCredentials.newBuilder().setUsername(LONG_NAME).setPassword("not the password").build()).build()))
        .isInstanceOfSatisfying(StatusRuntimeException.class,
            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED));

    final Entry entry = single("Failed to authenticate user");
    assertThat(entry.message()).contains("first line  second line nnn");
    assertOneShortLine(entry);
  }

  private Entry single(final String text) {
    final List<Entry> found = entries.stream().filter(e -> e.message().contains(text)).toList();
    assertThat(found).as("records containing '%s'", text).hasSize(1);
    return found.getFirst();
  }

  private static void assertOneShortLine(final Entry entry) {
    assertThat(entry.message().length()).isLessThan(MAX_RECORD);
    assertThat(entry.message()).doesNotContain("\r").doesNotContain("\n");
  }
}
