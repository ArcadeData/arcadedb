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
 * A property whose name starts with {@code @} but is not record metadata ({@code @special}) is an ordinary property
 * ({@code MutableDocument.isReservedName}), which {@code CreateRecord}, {@code UpdateRecord} and SQL store. The rows of
 * {@code BulkInsert}, {@code InsertStream} and {@code InsertBidirectional} skipped every name that starts with {@code @}, so the
 * property was dropped silently while the row was counted as inserted.
 */
public class GrpcAtPrefixedPropertyInsertIT extends BaseGrpcServerTest {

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

  private static GrpcValue number(final long value) {
    return GrpcValue.newBuilder().setInt64Value(value).build();
  }

  private InsertSummary bulk(final String type, final InsertOptions.ConflictMode mode, final GrpcRecord... rows) {
    final InsertOptions.Builder options = InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(type).setConflictMode(mode);
    if (mode != InsertOptions.ConflictMode.CONFLICT_ERROR)
      options.addKeyColumns("k");
    final BulkInsertRequest.Builder request = BulkInsertRequest.newBuilder().setOptions(options);
    for (final GrpcRecord row : rows)
      request.addRows(row);
    return stub.bulkInsert(request.build());
  }

  /** The value of {@code @special} of the one record of {@code type} whose k is {@code k}, read by SQL. */
  private long special(final String type, final String k) {
    final ExecuteQueryResponse response = stub.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName())
        .setQuery("SELECT `@special` AS s FROM " + type + " WHERE k = '" + k + "'").build());
    return response.getResults(0).getRecords(0).getPropertiesMap().get("s").getInt64Value();
  }

  @Test
  void anAtPrefixedNameThatIsNotMetadataIsStoredAsAProperty() {
    final long suffix = System.currentTimeMillis();
    final String docType = "AtDoc" + suffix;
    final String vType = "AtV" + suffix;
    final String eType = "AtE" + suffix;
    cmd("CREATE DOCUMENT TYPE " + docType);
    cmd("CREATE VERTEX TYPE " + vType);
    cmd("CREATE EDGE TYPE " + eType);

    // the metadata a row read from the database carries goes along and is still skipped
    final GrpcRecord.Builder doc = GrpcRecord.newBuilder().putProperties("k", text("doc")).putProperties("@special", number(7))
        .putProperties("@rid", text("#1:0")).putProperties("@type", text("Other")).putProperties("@cat", text("v"));
    assertThat(bulk(docType, InsertOptions.ConflictMode.CONFLICT_ERROR, doc.build()).getInserted()).isEqualTo(1);
    assertThat(special(docType, "doc")).isEqualTo(7);
    assertThat(count("SELECT count(*) AS n FROM " + docType)).isEqualTo(1);

    final GrpcRecord.Builder from = GrpcRecord.newBuilder().putProperties("k", text("from")).putProperties("@special", number(8));
    final GrpcRecord.Builder to = GrpcRecord.newBuilder().putProperties("k", text("to"));
    assertThat(bulk(vType, InsertOptions.ConflictMode.CONFLICT_ERROR, from.build(), to.build()).getInserted()).isEqualTo(2);
    assertThat(special(vType, "from")).isEqualTo(8);

    final String fromRid = cmd("SELECT FROM " + vType + " WHERE k = 'from'").getRecords(0).getRid();
    final String toRid = cmd("SELECT FROM " + vType + " WHERE k = 'to'").getRecords(0).getRid();
    final GrpcRecord.Builder edge = GrpcRecord.newBuilder().putProperties("out", text(fromRid)).putProperties("in", text(toRid))
        .putProperties("k", text("edge")).putProperties("@special", number(9)).putProperties("@in", text(fromRid));
    assertThat(bulk(eType, InsertOptions.ConflictMode.CONFLICT_ERROR, edge.build()).getInserted()).isEqualTo(1);
    assertThat(special(eType, "edge")).isEqualTo(9);
    assertThat(count("SELECT count(*) AS n FROM (SELECT expand(out('" + eType + "')) FROM " + fromRid + ")")).isEqualTo(1);
  }

  @Test
  void anUpsertMergesAnAtPrefixedProperty() {
    final String docType = "AtUpsert" + System.currentTimeMillis();
    cmd("CREATE DOCUMENT TYPE " + docType);
    cmd("INSERT INTO " + docType + " SET k = 'a', `@special` = 1");

    final InsertSummary summary = bulk(docType, InsertOptions.ConflictMode.CONFLICT_UPDATE,
        GrpcRecord.newBuilder().putProperties("k", text("a")).putProperties("@special", number(2)).build());

    assertThat(summary.getUpdated()).isEqualTo(1);
    assertThat(special(docType, "a")).isEqualTo(2);
  }
}
