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
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #15953
/**
 * Issue #15953, on a server with the interceptors in the order the plugin registers them: a call the metrics interceptor
 * counted and another interceptor then refused - the admission gate, the request size limit, the authentication of an
 * administrative request - has one duration and is one error, with the status its client received. What is counted does not
 * change: a call of the data plane refused for its credentials never reaches the metrics interceptor.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class GrpcMetricsRefusedCallTest extends BaseGrpcServerTest {
  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password",
      Metadata.ASCII_STRING_MARSHALLER);

  private static final String QUERY = ArcadeDbServiceGrpc.getExecuteQueryMethod().getFullMethodName();
  private static final String PING  = ArcadeDbAdminServiceGrpc.getPingMethod().getFullMethodName();

  private ManagedChannel channel;
  private Channel        authenticated;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void connect() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    authenticated = ClientInterceptors.intercept(channel, new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(final MethodDescriptor<ReqT, RespT> method,
          final CallOptions callOptions, final Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
          @Override
          public void start(final Listener<RespT> responseListener, final Metadata headers) {
            headers.put(USER_HEADER, "root");
            headers.put(PASSWORD_HEADER, DEFAULT_PASSWORD_FOR_TESTS);
            super.start(responseListener, headers);
          }
        };
      }
    });
  }

  @AfterEach
  void disconnect() throws InterruptedException {
    GlobalConfiguration.QUERY_MAX_CONCURRENT.reset();
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.reset();
    if (channel != null) {
      channel.shutdownNow();
      channel.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void aQueryRefusedByTheAdmissionGateHasADurationAndIsAnError() throws Exception {
    // A query the server answers first: the meters it is compared with exist, and the gate is the only thing that changes
    assertThat(status(() -> query(authenticated))).isEqualTo(Status.Code.OK);

    GlobalConfiguration.QUERY_MAX_CONCURRENT.setValue(1);
    GlobalConfiguration.QUERY_QUEUE_TIMEOUT.setValue(0L);
    final Meters before = new Meters(QUERY);

    // On a thread of its own: a thread that holds a slot shares it with the next call it admits
    final QueryAdmissionGate.Ticket busy = CompletableFuture.supplyAsync(() -> QueryAdmissionGate.getInstance().admit())
        .get(30, TimeUnit.SECONDS);
    final Status.Code refused;
    try {
      refused = status(() -> query(authenticated));
    } finally {
      busy.close();
    }

    assertThat(refused).as("the query was refused").isNotEqualTo(Status.Code.OK);
    assertRecordedOnce(before, refused);
  }

  @Test
  void anAdministrativeRequestOverTheSizeLimitHasADurationAndIsAnError() {
    final Meters before = new Meters(PING);

    final Status.Code refused = status(() -> ping("x".repeat(GrpcRequestSizeLimit.MAX_REQUEST_BYTES + 1)));

    assertThat(refused).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertRecordedOnce(before, refused);
  }

  /** An administrative request carries its credentials in its body, so it is counted before they are read. */
  @Test
  void anAdministrativeRequestRefusedForItsCredentialsHasADurationAndIsAnError() {
    final Meters before = new Meters(PING);

    final Status.Code refused = status(() -> ping("not-the-password"));

    assertThat(refused).isEqualTo(Status.Code.UNAUTHENTICATED);
    assertRecordedOnce(before, refused);
  }

  /** The outer part of the interceptor sees this call closed too, and must leave it as uncounted as it was. */
  @Test
  void aQueryRefusedForItsCredentialsStaysUncounted() {
    final Meters before = new Meters(QUERY);

    assertThat(status(() -> query(channel))).isEqualTo(Status.Code.UNAUTHENTICATED);

    final Meters after = new Meters(QUERY);
    assertThat(after.requests).isEqualTo(before.requests);
    assertThat(after.durations).isEqualTo(before.durations);
    assertThat(after.errors).isEqualTo(before.errors);
  }

  private void query(final Channel through) {
    ArcadeDbServiceGrpc.newBlockingStub(through).executeQuery(ExecuteQueryRequest.newBuilder()//
        .setDatabase(getDatabaseName())//
        .setQuery("SELECT 1")//
        .setCredentials(DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS))//
        .build());
  }

  private void ping(final String password) {
    ArcadeDbAdminServiceGrpc.newBlockingStub(channel).ping(PingRequest.newBuilder()//
        .setCredentials(DatabaseCredentials.newBuilder().setUsername("root").setPassword(password)).build());
  }

  /** The status the client received. */
  private static Status.Code status(final Runnable call) {
    try {
      call.run();
      return Status.Code.OK;
    } catch (final StatusRuntimeException e) {
      return e.getStatus().getCode();
    }
  }

  /** One more request, one more duration and one more error since {@code before}, both tagged {@code status} and no other. */
  private static void assertRecordedOnce(final Meters before, final Status.Code status) {
    final Meters after = new Meters(before.method);
    assertThat(after.requests - before.requests).as("requests of %s", before.method).isEqualTo(1.0);
    assertThat(after.durations - before.durations).as("a call that is no longer in flight has a duration").isEqualTo(1L);
    assertThat(after.errors - before.errors).as("a call that did not end OK is an error").isEqualTo(1.0);
    assertThat(after.durations(status) - before.durations(status)).as("the status the client received").isEqualTo(1L);
    assertThat(after.errors(status) - before.errors(status)).as("the status the client received").isEqualTo(1.0);
  }

  /** The gRPC meters of one method at the time it is built: the registry is the server's, shared by every test of the JVM. */
  private static final class Meters {
    private final String   method;
    private final double   requests;
    private final long     durations;
    private final double   errors;
    private final long[]   durationsByStatus = new long[Status.Code.values().length];
    private final double[] errorsByStatus    = new double[Status.Code.values().length];

    private Meters(final String method) {
      this.method = method;
      double requestCount = 0;
      for (final Counter counter : Metrics.globalRegistry.find(GrpcMetricsInterceptor.REQUESTS_METER).tag("method", method).counters())
        requestCount += counter.count();
      requests = requestCount;

      long durationCount = 0;
      for (final Timer timer : Metrics.globalRegistry.find(GrpcMetricsInterceptor.DURATION_METER).tag("method", method).timers()) {
        durationCount += timer.count();
        durationsByStatus[Status.Code.valueOf(timer.getId().getTag("status")).ordinal()] += timer.count();
      }
      durations = durationCount;

      double errorCount = 0;
      for (final Counter counter : Metrics.globalRegistry.find(GrpcMetricsInterceptor.ERRORS_METER).tag("method", method).counters()) {
        errorCount += counter.count();
        errorsByStatus[Status.Code.valueOf(counter.getId().getTag("status")).ordinal()] += counter.count();
      }
      errors = errorCount;
    }

    private long durations(final Status.Code status) {
      return durationsByStatus[status.ordinal()];
    }

    private double errors(final Status.Code status) {
      return errorsByStatus[status.ordinal()];
    }
  }
}
