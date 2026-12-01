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
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.reflection.v1alpha.ServerReflectionGrpc;
import io.grpc.reflection.v1alpha.ServerReflectionRequest;
import io.grpc.reflection.v1alpha.ServerReflectionResponse;
import io.grpc.reflection.v1alpha.ServiceResponse;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The size a request is decoded to, on a real server: the health, reflection and administrative services accept a request of at
 * most 1 MB once decoded, however it is encoded on the wire, and answer a larger one RESOURCE_EXHAUSTED. The data-plane service
 * keeps the server-wide limit.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class GrpcRequestSizeTest extends BaseGrpcServerTest {
  /** Well above the size limit of those methods. */
  private static final int OVERSIZED = 4 * 1024 * 1024;
  /** Below the limit, with room for the rest of the request. */
  private static final int WITHIN    = 900 * 1024;

  private ManagedChannel channel;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void connect() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
  }

  @AfterEach
  void disconnect() throws InterruptedException {
    if (channel != null) {
      channel.shutdownNow();
      channel.awaitTermination(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void anOversizedHealthRequestIsRefused() {
    final HealthGrpc.HealthBlockingStub stub = HealthGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
        .withCompression("gzip");

    final HealthCheckRequest request = HealthCheckRequest.newBuilder().setService("x".repeat(OVERSIZED)).build();

    assertThat(refusal(() -> stub.check(request))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void aHealthRequestWithinTheLimitIsAnswered() {
    final HealthGrpc.HealthBlockingStub stub = HealthGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS)
        .withCompression("gzip");

    // an unknown service: the handler answers NOT_FOUND, which only a request that was decoded can get
    final HealthCheckRequest request = HealthCheckRequest.newBuilder().setService("x".repeat(WITHIN)).build();

    assertThat(refusal(() -> stub.check(request))).isEqualTo(Status.Code.NOT_FOUND);
    assertThat(stub.check(HealthCheckRequest.getDefaultInstance()).getStatus()).isNotNull();
  }

  @Test
  void anOversizedReflectionRequestIsRefused() throws InterruptedException {
    final ReflectionCall call = new ReflectionCall();
    call.send(ServerReflectionRequest.newBuilder().setFileByFilename("x".repeat(OVERSIZED)).build());

    assertThat(call.await()).as("the stream ended").isTrue();
    assertThat(call.failure.get()).as("the stream is refused").isNotNull();
    assertThat(Status.fromThrowable(call.failure.get()).getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
    assertThat(call.responses.get()).as("nothing was answered").isZero();
  }

  @Test
  void aReflectionRequestWithinTheLimitIsAnswered() throws InterruptedException {
    final ReflectionCall call = new ReflectionCall();
    call.send(ServerReflectionRequest.newBuilder().setListServices("").build());

    assertThat(call.awaitResponse()).as("the list of services was answered").isTrue();
    assertThat(call.failure.get()).isNull();
    assertThat(call.listedServices.get()).contains(ArcadeDbAdminServiceGrpc.SERVICE_NAME).contains(ArcadeDbServiceGrpc.SERVICE_NAME);
  }

  @Test
  void anOversizedAdminRequestWithWrongCredentialsIsRefusedByItsSize() {
    final ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub admin = admin();

    final GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder()
        .setCredentials(DatabaseCredentials.newBuilder().setUsername("root").setPassword("not-the-password"))
        .setName("x".repeat(OVERSIZED)).build();

    assertThat(refusal(() -> admin.getDatabaseInfo(request))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void anOversizedAdminRequestWithoutCredentialsIsRefusedByItsSize() {
    final ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub admin = admin();

    final GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder().setName("x".repeat(OVERSIZED)).build();

    assertThat(refusal(() -> admin.getDatabaseInfo(request))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void anOversizedAdminRequestWithValidCredentialsIsRefusedByItsSize() {
    final ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub admin = admin();

    final GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder().setCredentials(rootCredentials())
        .setName("x".repeat(OVERSIZED)).build();

    assertThat(refusal(() -> admin.getDatabaseInfo(request))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void anOversizedPlainAdminRequestIsRefused() {
    final ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub plain = ArcadeDbAdminServiceGrpc.newBlockingStub(channel)
        .withDeadlineAfter(60, TimeUnit.SECONDS);

    final GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder().setCredentials(rootCredentials())
        .setName("x".repeat(2 * 1024 * 1024)).build();

    assertThat(refusal(() -> plain.getDatabaseInfo(request))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
  }

  @Test
  void anAdminRequestWithinTheLimitIsAnswered() {
    final ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub admin = admin();

    // a database that does not exist: the handler answers NOT_FOUND, which only a request that was decoded and authenticated gets
    final GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder().setCredentials(rootCredentials())
        .setName("x".repeat(WITHIN)).build();
    assertThat(refusal(() -> admin.getDatabaseInfo(request))).isEqualTo(Status.Code.NOT_FOUND);

    final PingResponse ping = admin.ping(PingRequest.newBuilder().setCredentials(rootCredentials()).build());
    assertThat(ping).isNotNull();
  }

  @Test
  void aDataRequestKeepsTheServerWideLimit() {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub data = ArcadeDbServiceGrpc.newBlockingStub(channel)
        .withDeadlineAfter(60, TimeUnit.SECONDS).withCompression("gzip").withInterceptors(MetadataUtils.newAttachHeadersInterceptor(rootHeaders()));

    // refused by the statement parser, which only a request that was decoded in full can reach
    final ExecuteCommandRequest request = ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(rootCredentials()).setLanguage("sql").setCommand("SELECT ) " + "x".repeat(OVERSIZED)).build();

    assertThat(refusal(() -> data.executeCommand(request))).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aDataRequestWithoutCredentialsIsRefused() {
    final ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub data = ArcadeDbServiceGrpc.newBlockingStub(channel)
        .withDeadlineAfter(60, TimeUnit.SECONDS).withCompression("gzip");

    final ExecuteCommandRequest request = ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setLanguage("sql")
        .setCommand("SELECT ) " + "x".repeat(OVERSIZED)).build();

    assertThat(refusal(() -> data.executeCommand(request))).isEqualTo(Status.Code.UNAUTHENTICATED);
  }

  private ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub admin() {
    return ArcadeDbAdminServiceGrpc.newBlockingStub(channel).withDeadlineAfter(60, TimeUnit.SECONDS).withCompression("gzip");
  }

  private static DatabaseCredentials rootCredentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private static Metadata rootHeaders() {
    final Metadata headers = new Metadata();
    headers.put(Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER), "root");
    headers.put(Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER), DEFAULT_PASSWORD_FOR_TESTS);
    return headers;
  }

  /** The status the call is refused with. */
  private static Status.Code refusal(final ThrowableAssert.ThrowingCallable call) {
    final StatusRuntimeException e = catchThrowableOfType(StatusRuntimeException.class, call);
    assertThat(e).as("the call is refused").isNotNull();
    return e.getStatus().getCode();
  }

  /** One reflection stream. */
  private final class ReflectionCall {
    final         AtomicReference<Throwable>    failure        = new AtomicReference<>();
    final         AtomicReference<List<String>> listedServices = new AtomicReference<>(List.of());
    final         AtomicInteger                 responses      = new AtomicInteger();
    private final CountDownLatch                ended          = new CountDownLatch(1);
    private final CountDownLatch                answered       = new CountDownLatch(1);

    void send(final ServerReflectionRequest request) {
      // the answer to a request that names a file it does not know may repeat the name, so the client accepts a larger answer than
      // the request is allowed to be: what ends the stream is then the server's decision, not the client's
      final StreamObserver<ServerReflectionRequest> requests = ServerReflectionGrpc.newStub(channel).withCompression("gzip")
          .withMaxInboundMessageSize(64 * 1024 * 1024).serverReflectionInfo(new StreamObserver<>() {
            @Override
            public void onNext(final ServerReflectionResponse response) {
              responses.incrementAndGet();
              listedServices.set(response.getListServicesResponse().getServiceList().stream()
                  .map(ServiceResponse::getName).toList());
              answered.countDown();
            }

            @Override
            public void onError(final Throwable t) {
              failure.set(t);
              ended.countDown();
            }

            @Override
            public void onCompleted() {
              ended.countDown();
            }
          });
      requests.onNext(request);
    }

    boolean await() throws InterruptedException {
      return ended.await(60, TimeUnit.SECONDS);
    }

    boolean awaitResponse() throws InterruptedException {
      return answered.await(60, TimeUnit.SECONDS);
    }
  }
}
