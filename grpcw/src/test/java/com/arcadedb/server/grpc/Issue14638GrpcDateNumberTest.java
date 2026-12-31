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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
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

// Regression: #14638
/**
 * Issue #14638: CreateRecord and UpdateRecord read a number sent for a DATE property as epoch milliseconds, so 19753 was stored as
 * 1970-01-01, where every other write path (SQL, BulkInsert, a parameter of ExecuteCommand) reads it as a count of days and stores
 * 2024-01-31 (#10910, #11025). The same RPC on a sub type stored 2024-01-31, because the property lookup found only the properties
 * the type declares itself and sent an inherited one down the generic path.
 */
public class Issue14638GrpcDateNumberTest extends BaseGrpcServerTest {
  private static final String TYPE     = "Dated14638";
  private static final String SUB_TYPE = "SubDated14638";
  private static final long   DAYS     = 19753L; // 2024-01-31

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
    stub = ArcadeDbServiceGrpc.newBlockingStub(ClientInterceptors.intercept(channel, new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(final MethodDescriptor<ReqT, RespT> method, final CallOptions callOptions,
          final Channel next) {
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
    }));

    final Database database = getServerDatabase(0, getDatabaseName());
    final DocumentType type = database.getSchema().createDocumentType(TYPE);
    type.createProperty("k", Type.STRING);
    type.createProperty("d", Type.DATE);
    type.createProperty("t", Type.DATETIME);
    type.createProperty("e", Type.EMBEDDED);
    database.getSchema().buildDocumentType().withName(SUB_TYPE).withSuperType(TYPE).create();
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void createReadsANumberForADateAsADayCount() {
    create(TYPE, "int64", "d", GrpcValue.newBuilder().setInt64Value(DAYS).build());
    create(TYPE, "int32", "d", GrpcValue.newBuilder().setInt32Value((int) DAYS).build());
    create(TYPE, "string", "d", GrpcValue.newBuilder().setStringValue(String.valueOf(DAYS)).build());

    assertThat(formatted("int64", "d")).isEqualTo("2024-01-31");
    assertThat(formatted("int32", "d")).isEqualTo("2024-01-31");
    assertThat(formatted("string", "d")).isEqualTo("2024-01-31");
  }

  @Test
  void createOnASubTypeReadsTheNumberAsTheDeclaringTypeDoes() {
    create(SUB_TYPE, "sub", "d", GrpcValue.newBuilder().setInt64Value(DAYS).build());
    create(TYPE, "declared", "d", GrpcValue.newBuilder().setInt64Value(DAYS).build());

    assertThat(formatted("sub", "d")).isEqualTo("2024-01-31");
    assertThat(formatted("declared", "d")).isEqualTo(formatted("sub", "d"));
  }

  @Test
  void aPartialUpdateReadsANumberForADateAsADayCount() {
    final String rid = create(TYPE, "update", "d", GrpcValue.newBuilder().setStringValue("2000-01-01").build());
    stub.updateRecord(UpdateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(rid)
        .setPartial(PropertiesUpdate.newBuilder().putProperties("d", GrpcValue.newBuilder().setInt64Value(DAYS).build()).build())
        .build());

    assertThat(formatted("update", "d")).isEqualTo("2024-01-31");
  }

  @Test
  void aPartialUpdateOnASubTypeReadsANumberForAnInheritedDateAsADayCount() {
    final String rid = create(SUB_TYPE, "update sub", "d", GrpcValue.newBuilder().setStringValue("2000-01-01").build());
    stub.updateRecord(UpdateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(rid)
        .setPartial(PropertiesUpdate.newBuilder().putProperties("d", GrpcValue.newBuilder().setInt64Value(DAYS).build()).build())
        .build());

    assertThat(formatted("update sub", "d")).isEqualTo("2024-01-31");
  }

  @Test
  void anEmbeddedDocumentOfASubTypeReadsANumberForAnInheritedDateAsADayCount() {
    // the embedded document's fields are converted against the embedded type, by the same lookup
    create(TYPE, "embedded", "e", GrpcValue.newBuilder().setEmbeddedValue(
        GrpcEmbedded.newBuilder().setType(SUB_TYPE).putFields("d", GrpcValue.newBuilder().setInt64Value(DAYS).build()).build()).build());

    assertThat(formatted("embedded", "e.d")).isEqualTo("2024-01-31");
  }

  @Test
  void aNumberNoDateCanHoldIsRefusedAsAnInvalidArgument() {
    // the engine's refusal of the number, not a date built from it by the service
    assertThatThrownBy(() -> create(TYPE, "out of range", "d", GrpcValue.newBuilder().setInt64Value(Long.MIN_VALUE).build()))
        .satisfies(t -> assertThat(((StatusRuntimeException) t).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT FROM " + TYPE + " WHERE k = ?",
        "out of range")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void theMillisecondsOfAMidnightStillReadAsThatDay() {
    create(TYPE, "midnight", "d", GrpcValue.newBuilder().setInt64Value(DAYS * 86_400_000L).build());
    assertThat(formatted("midnight", "d")).isEqualTo("2024-01-31");
  }

  @Test
  void aNumberForADatetimeIsStillEpochMilliseconds() {
    create(TYPE, "datetime", "t", GrpcValue.newBuilder().setInt64Value(DAYS * 86_400_000L + 1_000L).build());
    assertThat(formatted("datetime", "t")).isEqualTo("2024-01-31");
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql",
        "SELECT t.asLong() AS ms FROM " + TYPE + " WHERE k = ?", "datetime")) {
      assertThat(((Number) rs.next().getProperty("ms")).longValue()).isEqualTo(DAYS * 86_400_000L + 1_000L);
    }
  }

  @Test
  void anInt32ForADatetimeIsStillRefusedAlsoOnASubType() {
    // the sub type used to skip the schema arms and store it: the lookup now finds the inherited property
    assertThatThrownBy(() -> create(TYPE, "int32 datetime", "t", GrpcValue.newBuilder().setInt32Value(1).build()))
        .satisfies(t -> assertThat(((StatusRuntimeException) t).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    assertThatThrownBy(() -> create(SUB_TYPE, "int32 datetime sub", "t", GrpcValue.newBuilder().setInt32Value(1).build()))
        .satisfies(t -> assertThat(((StatusRuntimeException) t).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
  }

  private String create(final String type, final String key, final String property, final GrpcValue value) {
    return stub.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType(type)
        .setRecord(GrpcRecord.newBuilder().setType(type).putProperties("k", GrpcValue.newBuilder().setStringValue(key).build())
            .putProperties(property, value).build()).build()).getRid();
  }

  private String formatted(final String key, final String property) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql",
        "SELECT " + property + ".format('yyyy-MM-dd', 'UTC') AS f FROM " + TYPE + " WHERE k = ?", key)) {
      return rs.next().getProperty("f");
    }
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }
}
