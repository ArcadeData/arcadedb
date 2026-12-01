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

import com.arcadedb.server.BaseGraphServerTest;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * A {@code decimal_value} carries its scale as a bare int32 and its unscaled value as up to a message of bytes. The server turned
 * both into a BigDecimal without any bound, and a statement that does arithmetic with it ({@code select :x + 1}) builds 10^scale:
 * seconds of CPU at a scale of 10^7 and minutes at 10^8, for a request of a dozen bytes. The HTTP API refuses a JSON number
 * whose exponent is beyond 1,000, so a value out of range is answered {@code INVALID_ARGUMENT} here too.
 */
class GrpcDecimalScaleBoundTest extends BaseGraphServerTest {

  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private static GrpcValue decimal(final GrpcDecimal.Builder d) {
    return GrpcValue.newBuilder().setDecimalValue(d).build();
  }

  private Throwable query(final GrpcValue x) {
    final ExecuteQueryRequest req = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setQuery("select :x + 1 as y").putParameters("x", x).build();
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteQueryResponse> resp = mock(StreamObserver.class);
    service.executeQuery(req, resp);
    final org.mockito.ArgumentCaptor<Throwable> error = org.mockito.ArgumentCaptor.forClass(Throwable.class);
    try {
      verify(resp, never()).onNext(any());
    } catch (final AssertionError accepted) {
      return null;
    }
    verify(resp).onError(error.capture());
    return error.getValue();
  }

  @Test
  void aScaleBeyondTheBoundIsRefusedAsInvalidArgument() {
    for (final int scale : new int[] { 1_000_000, -1_000_000, Integer.MAX_VALUE, Integer.MIN_VALUE }) {
      final Throwable refusal = query(decimal(GrpcDecimal.newBuilder().setUnscaled(1).setScale(scale)));
      assertThat(refusal).as("scale %d", scale).isInstanceOf(StatusRuntimeException.class);
      assertThat(((StatusRuntimeException) refusal).getStatus().getCode()).as("scale %d", scale).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }
  }

  @Test
  void anUnscaledValueBeyondTheBoundIsRefusedAsInvalidArgument() {
    final Throwable refusal = query(decimal(GrpcDecimal.newBuilder().setUnscaledBytes(ByteString.copyFrom(new byte[1024])).setScale(2)));
    assertThat(refusal).isInstanceOf(StatusRuntimeException.class);
    assertThat(((StatusRuntimeException) refusal).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aDecimalOfTextWithAScaleBeyondTheBoundIsRefusedForADecimalProperty() {
    exec("CREATE DOCUMENT TYPE DecimalScaleBound IF NOT EXISTS");
    exec("CREATE PROPERTY DecimalScaleBound.d IF NOT EXISTS DECIMAL");
    final CreateRecordRequest req = CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setType("DecimalScaleBound")
        .setRecord(GrpcRecord.newBuilder().putProperties("d", GrpcValue.newBuilder().setStringValue("1E-1000000").build())).build();
    @SuppressWarnings("unchecked")
    final StreamObserver<CreateRecordResponse> resp = mock(StreamObserver.class);
    service.createRecord(req, resp);
    verify(resp, never()).onNext(any());
    final org.mockito.ArgumentCaptor<Throwable> error = org.mockito.ArgumentCaptor.forClass(Throwable.class);
    verify(resp).onError(error.capture());
    assertThat(((StatusRuntimeException) error.getValue()).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void decimalsOfRealisticPrecisionStillWork() {
    // 38 digits, the widest a DECIMAL(38, s) column holds, and a scale of 18: well inside the bound
    final java.math.BigInteger unscaled = new java.math.BigInteger("12345678901234567890123456789012345678");
    final GrpcValue x = decimal(GrpcDecimal.newBuilder().setUnscaledBytes(ByteString.copyFrom(unscaled.toByteArray())).setScale(18));

    final ExecuteQueryRequest req = ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setQuery("select :x + 1 as y").putParameters("x", x).build();
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteQueryResponse> resp = mock(StreamObserver.class);
    service.executeQuery(req, resp);

    verify(resp, never()).onError(any());
    final org.mockito.ArgumentCaptor<ExecuteQueryResponse> answer = org.mockito.ArgumentCaptor.forClass(ExecuteQueryResponse.class);
    verify(resp).onNext(answer.capture());
    assertThat(answer.getValue().getResults(0).getRecordsCount()).isEqualTo(1);
  }

  private void exec(final String sql) {
    final ExecuteCommandRequest req = ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setCommand(sql).build();
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteCommandResponse> resp = mock(StreamObserver.class);
    service.executeCommand(req, resp);
  }
}
