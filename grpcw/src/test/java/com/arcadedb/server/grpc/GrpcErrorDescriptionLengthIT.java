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
import com.arcadedb.exception.DuplicatedKeyException;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * Issue #12567: a statement whose error text was longer than the metadata a gRPC client receives was answered with a bare
 * {@code RESOURCE_EXHAUSTED} instead of the error. Sent through a real server and a stock grpc-java client, whose default
 * limit on the metadata it receives is 8 KB.
 * <p>
 * Issue #13440: the same for a status built outside the error mapper, which names what the request named, and for the
 * trailers a duplicated key travels in.
 */
public class GrpcErrorDescriptionLengthIT extends BaseGrpcServerTest {
  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().maxInboundMessageSize(8 * 1024 * 1024)
        .build();
    final Metadata headers = new Metadata();
    headers.put(Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER), "root");
    headers.put(Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER), DEFAULT_PASSWORD_FOR_TESTS);
    stub = ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
  }

  @AfterEach
  void teardownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void aSyntaxErrorInAOneMegabyteStatementIsAnsweredWithTheError() {
    final String statement = "SELECT ) " + "x".repeat(1_000_000);

    // The whole syntax error fits: the quote and the caret under it
    assertThat(refusal(statement, Status.Code.INVALID_ARGUMENT)).contains("SQL syntax error").contains("\n       ^");
  }

  @Test
  void aSyntaxErrorInALongNonAsciiStatementIsAnsweredWithTheError() {
    // Every CJK character takes 9 bytes on the wire once UTF-8 and percent-encoded
    final String statement = "SELECT ) '" + "\u8868".repeat(100_000) + "'";

    assertThat(refusal(statement, Status.Code.INVALID_ARGUMENT)).contains("SQL syntax error").endsWith("... (truncated)");
  }

  @Test
  void aMissingTypeWithALongNameIsAnsweredWithTheError() {
    // Not a syntax error: the engine's own message names the type, as long as the statement
    final String statement = "SELECT FROM " + "x".repeat(100_000);

    assertThat(refusal(statement, Status.Code.NOT_FOUND)).contains("Type with name 'xxx").endsWith("... (truncated)");
  }

  // Regression: #13440
  @Test
  void aMissingDatabaseWithALongNameIsAnsweredWithTheError() {
    // Built by the admin service itself, not by the error mapper
    final GetDatabaseInfoRequest request = GetDatabaseInfoRequest.newBuilder().setCredentials(credentials())
        .setName("x".repeat(100_000)).build();

    final ArcadeDbAdminServiceGrpc.ArcadeDbAdminServiceBlockingStub admin = ArcadeDbAdminServiceGrpc.newBlockingStub(channel);
    assertThat(refusal(() -> admin.withDeadlineAfter(60, TimeUnit.SECONDS).getDatabaseInfo(request), Status.Code.NOT_FOUND))
        .startsWith("Database not found: xxx").endsWith("... (truncated)");
  }

  // Regression: #13440
  @Test
  void aPointOfALongMeasurementIsAnsweredWithTheError() {
    final TimeSeriesWriteRequest write = pointWithoutATagKey("x".repeat(100_000));

    assertThat(refusal(() -> stub.withDeadlineAfter(60, TimeUnit.SECONDS).timeSeriesWrite(write), Status.Code.INVALID_ARGUMENT))
        .startsWith("Missing tag key on a TimeSeriesPoint of type 'xxx").endsWith("... (truncated)");
  }

  // Regression: #13440
  @Test
  void aPointOfALongNonAsciiMeasurementIsAnsweredWithTheError() {
    // A few thousand characters are enough: each takes 9 bytes on the wire
    final TimeSeriesWriteRequest write = pointWithoutATagKey("\u8868".repeat(3_000));

    assertThat(refusal(() -> stub.withDeadlineAfter(60, TimeUnit.SECONDS).timeSeriesWrite(write), Status.Code.INVALID_ARGUMENT))
        .startsWith("Missing tag key on a TimeSeriesPoint of type '\u8868").endsWith("... (truncated)");
  }

  // Regression: #13440
  @Test
  void aDuplicatedLongKeyIsAnsweredWithTheError() {
    command("CREATE DOCUMENT TYPE LongKey13440");
    command("CREATE PROPERTY LongKey13440.name STRING");
    command("CREATE INDEX ON LongKey13440 (name) UNIQUE");
    // The key is sent twice over: in the description, and Base64-encoded in a trailer of its own
    final String insert = "INSERT INTO LongKey13440 SET name = '" + "k".repeat(4_000) + "'";
    command(insert);

    final StatusRuntimeException e = catchThrowableOfType(StatusRuntimeException.class, () -> command(insert));

    assertThat(e).as("the second insert is refused").isNotNull();
    assertThat(e.getStatus().getCode()).as(e.getStatus().toString()).isEqualTo(Status.Code.ALREADY_EXISTS);
    assertThat(e.getStatus().getDescription()).contains("Duplicated key");
    assertThat(e.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).isEqualTo(DuplicatedKeyException.class.getName());
    assertThat(e.getTrailers().get(GrpcErrorMapper.DUP_INDEX_KEY)).isEqualTo(GrpcErrorMapper.encodeTrailer("LongKey13440[name]"));
    // Left out rather than cut: a cut Base64 text would be rebuilt as other keys
    assertThat(e.getTrailers().containsKey(GrpcErrorMapper.DUP_KEYS_KEY)).isFalse();
  }

  private TimeSeriesWriteRequest pointWithoutATagKey(final String measurement) {
    return TimeSeriesWriteRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setType(measurement)
        .addPoints(TimeSeriesPoint.newBuilder()
            .setTimestamp(1_700_000_000_000L)
            .putTags("", GrpcValue.newBuilder().setStringValue("east").build())
            .putFields("value", GrpcValue.newBuilder().setDoubleValue(1.0).build()))
        .build();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private ExecuteCommandResponse command(final String statement) {
    return stub.withDeadlineAfter(60, TimeUnit.SECONDS).executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setCredentials(credentials())
        .setLanguage("sql")
        .setCommand(statement)
        .build());
  }

  /**
   * The description the statement is refused with, after checking the status it is refused with.
   */
  private String refusal(final String statement, final Status.Code code) {
    return refusal(() -> command(statement), code);
  }

  /**
   * The description the call is refused with, after checking the status it is refused with.
   */
  private static String refusal(final ThrowableAssert.ThrowingCallable call, final Status.Code code) {
    final StatusRuntimeException e = catchThrowableOfType(StatusRuntimeException.class, call);
    assertThat(e).as("the call is refused").isNotNull();
    assertThat(e.getStatus().getCode()).as(e.getStatus().toString()).isEqualTo(code);
    return e.getStatus().getDescription();
  }
}
