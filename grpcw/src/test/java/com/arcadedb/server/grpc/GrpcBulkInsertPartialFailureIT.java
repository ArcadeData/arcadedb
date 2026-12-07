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

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code BulkInsert} that fails at the commit of a later batch ({@code PER_BATCH}) has stored the batches before it. It answered an
 * error status with no counts, so the client could not tell what stood and a retry inserted those rows again. It now answers the
 * summary of what stands, as {@code InsertStream} does; a failure with nothing committed is still an error status.
 */
public class GrpcBulkInsertPartialFailureIT extends BaseGrpcServerTest {

  private static final Metadata.Key<String> USER_HEADER     = Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> PASSWORD_HEADER = Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER);
  private static final Metadata.Key<String> DATABASE_HEADER = Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER);

  private ManagedChannel                                  channel;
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
        return new ForwardingClientCall.SimpleForwardingClientCall<>(next.newCall(method, callOptions)) {
          @Override
          public void start(final Listener<RespT> responseListener, final Metadata headers) {
            headers.put(USER_HEADER, "root");
            headers.put(PASSWORD_HEADER, DEFAULT_PASSWORD_FOR_TESTS);
            headers.put(DATABASE_HEADER, getDatabaseName());
            super.start(responseListener, headers);
          }
        };
      }
    });
    stub = ArcadeDbServiceGrpc.newBlockingStub(authenticated);
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  private void cmd(final String sql) {
    stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(sql).build());
  }

  private long stored(final String typeName) {
    final ExecuteQueryResponse response = stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setQuery("SELECT count(*) AS n FROM " + typeName).build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("n").getInt64Value();
  }

  private InsertSummary bulk(final String type, final InsertOptions.TransactionMode mode, final long... keys) {
    final BulkInsertRequest.Builder request = BulkInsertRequest.newBuilder().setOptions(
        InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type).setTransactionMode(mode).setServerBatchSize(3));
    for (final long key : keys)
      request.addRows(GrpcRecord.newBuilder().putProperties("k", GrpcValue.newBuilder().setInt64Value(key).build()));
    return stub.bulkInsert(request.build());
  }

  /** A document type with a unique key. The fixture gives every test a database of its own, so the name need not be unique. */
  private String keyedType(final String type) {
    cmd("CREATE DOCUMENT TYPE " + type);
    cmd("CREATE PROPERTY " + type + ".k LONG");
    cmd("CREATE INDEX ON " + type + " (k) UNIQUE");
    return type;
  }

  @Test
  void aFailureAfterACommittedBatchAnswersTheCountsOfWhatStands() {
    final String type = keyedType("PartialBatch");

    // batches of 3: rows 0,1,2 commit, the batch 2,3,4 is refused at its commit (the key 2 is stored), 5 and 6 are never applied
    final InsertSummary summary = bulk(type, InsertOptions.TransactionMode.PER_BATCH, 0, 1, 2, 2, 3, 4, 5, 6);

    assertThat(stored(type)).isEqualTo(3);
    assertThat(summary.getReceived()).isEqualTo(8);
    assertThat(summary.getInserted()).as("inserted counts what stands").isEqualTo(3);
    assertThat(summary.getFailed()).isEqualTo(5);
    assertThat(summary.getErrorsList()).anyMatch(e -> "CONFLICT".equals(e.getCode()) && e.getRowIndex() == -1);
  }

  @Test
  void aFailureAfterACommittedRowAnswersTheCountsOfWhatStands() {
    final String type = keyedType("PartialRow");

    // every row is its own transaction: 0 and 1 commit, the second 1 is refused at its commit, 2 is never applied
    final InsertSummary summary = bulk(type, InsertOptions.TransactionMode.PER_ROW, 0, 1, 1, 2);

    assertThat(stored(type)).isEqualTo(2);
    assertThat(summary.getReceived()).isEqualTo(4);
    assertThat(summary.getInserted()).as("inserted counts what stands").isEqualTo(2);
    assertThat(summary.getFailed()).isEqualTo(2);
    assertThat(summary.getErrorsList()).hasSize(1);
    assertThat(summary.getErrorsList()).anyMatch(e -> "CONFLICT".equals(e.getCode()) && e.getRowIndex() == -1);
  }

  @Test
  void aFailureOfTheOnlyCommitIsStillAnErrorStatus() {
    final String type = keyedType("PartialRequest");
    cmd("INSERT INTO " + type + " SET k = 2");

    // one transaction for the whole request: its commit is refused, so nothing of the call stands and the status says so
    assertThatThrownBy(() -> bulk(type, InsertOptions.TransactionMode.PER_REQUEST, 0, 1, 2, 3)).isInstanceOfSatisfying(
        StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS));
    assertThat(stored(type)).isEqualTo(1);
  }

  @Test
  void aFailureWithNothingCommittedIsStillAnErrorStatus() {
    final String type = keyedType("PartialNothing");
    cmd("INSERT INTO " + type + " SET k = 0");

    assertThatThrownBy(() -> bulk(type, InsertOptions.TransactionMode.PER_BATCH, 0, 1, 2, 3)).isInstanceOfSatisfying(
        StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.ALREADY_EXISTS));
    assertThat(stored(type)).isEqualTo(1);
  }
}
