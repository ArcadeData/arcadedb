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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A malformed record id over gRPC is a client error, not a server fault.
 * <p>
 * The engine's {@link com.arcadedb.database.RID#RID(String)} throws an {@link IndexOutOfBoundsException} for a record id
 * whose second part is missing ({@code "#1:"}), because the split it reads returns one part where it expects two. The gRPC
 * surface handed that exception to the error mapper, which does not know it, and answered {@code INTERNAL} - "the server
 * broke, safe to retry" - where every other malformed record id ({@code "#abc:def"}, {@code "notarid"}) answers
 * {@code INVALID_ARGUMENT}. The HTTP surface never had the problem: its {@code $rid} parameter marker checks the shape
 * before it converts.
 * <p>
 * The test pins the contract for every RPC that reads a record id out of the request: the answer is
 * {@code INVALID_ARGUMENT}, and the server is still serving afterwards.
 */
public class GrpcMalformedRidTest extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER =
      Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER =
      Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Channel authenticated = ClientInterceptors.intercept(channel, new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(final MethodDescriptor<ReqT, RespT> method,
          final CallOptions callOptions, final Channel next) {
        return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(next.newCall(method, callOptions)) {
          @Override
          public void start(final Listener<RespT> responseListener, final Metadata headers) {
            headers.put(USER_HEADER, "root");
            headers.put(PASSWORD_HEADER, DEFAULT_PASSWORD_FOR_TESTS);
            super.start(responseListener, headers);
          }
        };
      }
    });
    stub = ArcadeDbServiceGrpc.newBlockingStub(authenticated);
  }

  @AfterEach
  void teardownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private static DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  /**
   * The record ids whose shape the engine's own parser cannot read. Every one of them used to answer {@code INTERNAL}:
   * the first three with an {@code IndexOutOfBoundsException}, the last with a {@code NoSuchElementException}.
   */
  @ParameterizedTest
  @ValueSource(strings = { "#1:", "#12:", "#1", "#" })
  void aMalformedRecordIdIsRefusedAsAClientError(final String rid) {
    final StatusRuntimeException error = catchStatus(() -> {
      stub.lookupByRid(LookupByRidRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setRid(rid)
          .build());
    });

    assertThat(error.getStatus().getCode()).as("the status of a lookup of '%s'", rid).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(error.getStatus().getDescription()).as("the message of a lookup of '%s'", rid)
        .contains("is not valid").doesNotContain("IndexOutOfBounds").doesNotContain("out of bounds");
  }

  @Test
  void aMalformedRecordIdIsRefusedTheSameWayByEveryRpcThatReadsOne() {
    final String rid = "#1:";

    assertThat(catchStatus(() -> {
      stub.deleteRecord(DeleteRecordRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setRid(rid)
          .build());
    }).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

    assertThat(catchStatus(() -> {
      stub.updateRecord(UpdateRecordRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setRid(rid)
          .build());
    }).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aMalformedRecordIdInALinkValueIsRefusedAsAClientError() {
    final GrpcValue link = GrpcValue.newBuilder()
        .setLinkValue(GrpcLink.newBuilder().setRid("#1:"))
        .setLogicalType("rid")
        .build();
    final ExecuteQueryRequest request = ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setQuery("SELECT $p AS v")
        .putParameters("p", link)
        .build();

    final StatusRuntimeException error = catchStatus(() -> {
      stub.executeQuery(request);
    });

    assertThat(error.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(error.getStatus().getDescription()).doesNotContain("out of bounds");
  }

  @Test
  void theServerKeepsServingAfterAMalformedRecordId() {
    catchStatus(() -> {
      stub.lookupByRid(LookupByRidRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setRid("#1:")
          .build());
    });

    final ExecuteQueryResponse response = stub.executeQuery(ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setQuery("SELECT 1 AS x")
        .build());

    assertThat(response.getResults(0).getRecords(0).getPropertiesMap()).containsKey("x");
  }

  @Test
  void aWellFormedRecordIdIsStillRead() {
    stub.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setCommand("CREATE DOCUMENT TYPE GrpcRidTarget")
        .build());
    final ExecuteCommandResponse created = stub.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setCommand("INSERT INTO GrpcRidTarget SET name = 'target'")
        .setReturnRows(true)
        .build());
    final String rid = created.getRecords(0).getRid();

    final LookupByRidResponse found = stub.lookupByRid(LookupByRidRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setRid(rid)
        .build());

    assertThat(found.getFound()).isTrue();
    assertThat(found.getRecord().getRid()).isEqualTo(rid);
  }

  /**
   * Runs the call and returns the status it refused with, so the test can read the code and the message.
   */
  private static StatusRuntimeException catchStatus(final ThrowingRunnable call) {
    try {
      call.run();
    } catch (final StatusRuntimeException e) {
      return e;
    }
    throw new AssertionError("the call did not fail");
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run();
  }
}
