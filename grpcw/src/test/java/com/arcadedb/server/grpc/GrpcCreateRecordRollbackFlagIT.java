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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code CreateRecord} ends the transaction it begins for itself as {@code UpdateRecord} and {@code DeleteRecord} do: the
 * {@code rollback} flag of the request's {@code TransactionContext} rolls the create back. It was ignored, so a create that asked
 * to be rolled back was committed.
 */
public class GrpcCreateRecordRollbackFlagIT extends BaseGrpcServerTest {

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

  private static GrpcValue text(final String s) {
    return GrpcValue.newBuilder().setStringValue(s).build();
  }

  private ExecuteCommandResponse cmd(final String sql) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCommand(sql).setReturnRows(true).build());
  }

  private long count(final String sql) {
    final ExecuteQueryResponse response = stub.executeQuery(
        ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setQuery(sql).build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("n").getInt64Value();
  }

  private GrpcRecord.Builder record(final Object... keyValues) {
    final GrpcRecord.Builder record = GrpcRecord.newBuilder();
    for (int i = 0; i < keyValues.length; i += 2)
      record.putProperties((String) keyValues[i], (GrpcValue) keyValues[i + 1]);
    return record;
  }

  private String create(final String type, final GrpcRecord.Builder record, final TransactionContext transaction) {
    final CreateRecordRequest.Builder request = CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setType(type).setRecord(record);
    if (transaction != null)
      request.setTransaction(transaction);
    return stub.createRecord(request.build()).getRid();
  }

  @Test
  void aCreateThatAsksForARollbackIsNotStored() {
    final long suffix = System.currentTimeMillis();
    final String docType = "RollbackDoc" + suffix;
    final String vType = "RollbackV" + suffix;
    final String eType = "RollbackE" + suffix;
    cmd("CREATE DOCUMENT TYPE " + docType);
    cmd("CREATE VERTEX TYPE " + vType);
    cmd("CREATE EDGE TYPE " + eType);
    final String from = create(vType, record("n", number(0)), null);
    final String to = create(vType, record("n", number(1)), null);

    for (final TransactionContext rollback : new TransactionContext[] { TransactionContext.newBuilder().setBegin(true).setRollback(true).build(),
        TransactionContext.newBuilder().setRollback(true).build() }) {
      create(docType, record("n", number(1)), rollback);
      create(vType, record("n", number(2)), rollback);
      create(eType, record("out", text(from), "in", text(to)), rollback);
    }

    assertThat(count("SELECT count(*) AS n FROM " + docType)).as("documents stored after a rollback").isZero();
    assertThat(count("SELECT count(*) AS n FROM " + vType)).as("vertices stored after a rollback, the two of the setup apart").isEqualTo(2);
    assertThat(count("SELECT count(*) AS n FROM " + eType)).as("edges stored after a rollback").isZero();
  }

  @Test
  void aCreateStillCommitsWithoutTheRollbackFlag() {
    final String docType = "RollbackCommitDoc" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + docType);

    create(docType, record("n", number(1)), null);
    create(docType, record("n", number(2)), TransactionContext.newBuilder().setBegin(true).setCommit(true).build());
    create(docType, record("n", number(3)), TransactionContext.newBuilder().setBegin(true).build());

    assertThat(count("SELECT count(*) AS n FROM " + docType)).isEqualTo(3);
  }

  private static GrpcValue number(final long value) {
    return GrpcValue.newBuilder().setInt64Value(value).build();
  }
}
