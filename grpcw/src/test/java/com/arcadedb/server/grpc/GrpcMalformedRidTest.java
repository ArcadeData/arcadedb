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
 * A malformed record id over gRPC is a client error, not a server fault (issue #14048).
 * <p>
 * The engine's {@link com.arcadedb.database.RID#RID(String)} threw an {@link IndexOutOfBoundsException} for a record id
 * whose second part is missing ({@code "#1:"}), because the split it reads returns one part where it expects two, and a
 * {@code NoSuchElementException} for the bare sigil ({@code "#"}). The gRPC error mapper does not know those, so it answered
 * {@code INTERNAL} - "the server broke, safe to retry" - where every other malformed record id ({@code "#abc:def"},
 * {@code "notarid"}) answers {@code INVALID_ARGUMENT}. The engine now refuses every malformed text with an
 * {@link IllegalArgumentException}.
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

  /**
   * The malformed record ids that were already answered as a client error keep that answer.
   */
  @ParameterizedTest
  @ValueSource(strings = { "#abc:def", "notarid", "#1;2", "1:2" })
  void aMalformedRecordIdThatWasAlreadyAClientErrorStillIs(final String rid) {
    final StatusRuntimeException error = catchStatus(() -> {
      stub.lookupByRid(LookupByRidRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setRid(rid)
          .build());
    });

    assertThat(error.getStatus().getCode()).as("the status of a lookup of '%s'", rid).isEqualTo(Status.Code.INVALID_ARGUMENT);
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

  /**
   * The endpoints of an edge are record ids too: {@code CreateRecord} of an edge reads them out of the {@code out} and
   * {@code in} properties.
   */
  @ParameterizedTest
  @ValueSource(strings = { "#1:", "#1", "#" })
  void aMalformedEndpointOfACreatedEdgeIsRefusedAsAClientError(final String malformed) {
    final String suffix = Integer.toString(malformed.length()) + System.nanoTime();
    final String vertexType = "MalformedRidV" + suffix;
    final String edgeType = "MalformedRidE" + suffix;
    command("CREATE VERTEX TYPE " + vertexType);
    command("CREATE EDGE TYPE " + edgeType);
    final String vertex = command("CREATE VERTEX " + vertexType + " SET n = 0").getRecords(0).getRid();

    for (final String[] endpoints : new String[][] { { malformed, vertex }, { vertex, malformed } }) {
      final StatusRuntimeException error = catchStatus(() -> {
        stub.createRecord(CreateRecordRequest.newBuilder()
            .setDatabase(getDatabaseName())
            .setCredentials(credentials())
            .setType(edgeType)
            .setRecord(GrpcRecord.newBuilder().putProperties("out", text(endpoints[0])).putProperties("in", text(endpoints[1])))
            .build());
      });

      assertThat(error.getStatus().getCode()).as("an edge %s -> %s", endpoints[0], endpoints[1]).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error.getStatus().getDescription()).contains("is not valid").doesNotContain("out of bounds");
    }
    assertThat(count("SELECT count(*) AS n FROM " + edgeType)).isZero();
  }

  /**
   * A bulk insert answers a row it cannot write as a failed row, with the reason. The reason of a malformed endpoint names the
   * record id, not the list the engine's parser was reading.
   */
  @Test
  void aMalformedEndpointOfABulkInsertedEdgeFailsTheRowWithTheReason() {
    final String suffix = Long.toString(System.nanoTime());
    final String vertexType = "MalformedRidBulkV" + suffix;
    final String edgeType = "MalformedRidBulkE" + suffix;
    command("CREATE VERTEX TYPE " + vertexType);
    command("CREATE EDGE TYPE " + edgeType);
    final String vertex = command("CREATE VERTEX " + vertexType + " SET n = 0").getRecords(0).getRid();

    for (final String[] endpoints : new String[][] { { "#1:", vertex }, { vertex, "#1:" }, { vertex, "#" } }) {
      final InsertSummary summary = stub.bulkInsert(BulkInsertRequest.newBuilder()
          .setDatabase(getDatabaseName())
          .setCredentials(credentials())
          .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(edgeType))
          .addRows(GrpcRecord.newBuilder().putProperties("out", text(endpoints[0])).putProperties("in", text(endpoints[1])))
          .build());

      assertThat(summary.getInserted()).as("an edge %s -> %s", endpoints[0], endpoints[1]).isZero();
      assertThat(summary.getFailed()).as("an edge %s -> %s", endpoints[0], endpoints[1]).isEqualTo(1);
      assertThat(summary.getErrors(0).getMessage()).as("an edge %s -> %s", endpoints[0], endpoints[1])
          .contains("is not valid").doesNotContain("out of bounds").doesNotContain("NoSuchElement");
    }
    assertThat(count("SELECT count(*) AS n FROM " + edgeType)).isZero();
  }

  /**
   * A LINK property is converted by its schema type, which reads the text the client sent as a record id.
   */
  @Test
  void aMalformedRecordIdForALinkPropertyIsRefusedAsAClientError() {
    final String type = "MalformedRidLink" + System.nanoTime();
    command("CREATE DOCUMENT TYPE " + type);
    command("CREATE PROPERTY " + type + ".ref LINK");

    for (final GrpcValue value : new GrpcValue[] { text("#1:"), GrpcValue.newBuilder().setLinkValue(GrpcLink.newBuilder().setRid("#1")).build() }) {
      final StatusRuntimeException error = catchStatus(() -> {
        stub.createRecord(CreateRecordRequest.newBuilder()
            .setDatabase(getDatabaseName())
            .setCredentials(credentials())
            .setType(type)
            .setRecord(GrpcRecord.newBuilder().putProperties("ref", value))
            .build());
      });

      assertThat(error.getStatus().getCode()).as("a LINK property set to %s", value.getKindCase()).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(error.getStatus().getDescription()).doesNotContain("out of bounds");
    }
    assertThat(count("SELECT count(*) AS n FROM " + type)).isZero();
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

  private static GrpcValue text(final String value) {
    return GrpcValue.newBuilder().setStringValue(value).build();
  }

  private ExecuteCommandResponse command(final String sql) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setCommand(sql)
        .setReturnRows(true)
        .build());
  }

  private long count(final String sql) {
    final ExecuteQueryResponse response = stub.executeQuery(ExecuteQueryRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setQuery(sql)
        .build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("n").getInt64Value();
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
