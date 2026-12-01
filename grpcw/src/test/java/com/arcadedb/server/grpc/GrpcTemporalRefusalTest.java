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
import com.google.protobuf.Timestamp;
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
 * A date text no date reads, and a {@code timestamp_value} {@code java.time} cannot hold, are mistakes of the caller. The
 * {@code DateTimeException} that refuses them is not an {@link IllegalArgumentException}, so CreateRecord, UpdateRecord and a
 * temporal parameter answered {@code INTERNAL}, as if the server had failed, where HTTP answers the same text 400 and the
 * bulk and stream inserts count the row as failed with the engine's refusal.
 */
class GrpcTemporalRefusalTest extends BaseGraphServerTest {
  private static final String[] TEMPORAL_TYPES = { "DATE", "DATETIME", "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS" };

  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
    exec("CREATE DOCUMENT TYPE TemporalRefusal IF NOT EXISTS");
    for (final String type : TEMPORAL_TYPES)
      exec("CREATE PROPERTY TemporalRefusal.p_" + type + " IF NOT EXISTS " + type);
  }

  @AfterEach
  void teardownService() {
    if (service != null)
      service.close();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private void exec(final String sql) {
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteCommandResponse> resp = mock(StreamObserver.class);
    service.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setCommand(sql).build(), resp);
  }

  private static GrpcValue text(final String value) {
    return GrpcValue.newBuilder().setStringValue(value).build();
  }

  private static GrpcValue timestamp(final long seconds, final String logicalType) {
    return GrpcValue.newBuilder().setTimestampValue(Timestamp.newBuilder().setSeconds(seconds)).setLogicalType(logicalType).build();
  }

  private Status.Code create(final String property, final GrpcValue value) {
    @SuppressWarnings("unchecked")
    final StreamObserver<CreateRecordResponse> resp = mock(StreamObserver.class);
    service.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType("TemporalRefusal")
        .setRecord(GrpcRecord.newBuilder().putProperties(property, value)).build(), resp);
    return code(resp);
  }

  private Status.Code update(final String property, final GrpcValue value) {
    @SuppressWarnings("unchecked")
    final StreamObserver<CreateRecordResponse> created = mock(StreamObserver.class);
    service.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType("TemporalRefusal")
        .setRecord(GrpcRecord.newBuilder().putProperties("tag", text("base"))).build(), created);
    final org.mockito.ArgumentCaptor<CreateRecordResponse> rid = org.mockito.ArgumentCaptor.forClass(CreateRecordResponse.class);
    verify(created).onNext(rid.capture());

    @SuppressWarnings("unchecked")
    final StreamObserver<UpdateRecordResponse> resp = mock(StreamObserver.class);
    service.updateRecord(UpdateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(rid.getValue().getRid())
        .setPartial(PropertiesUpdate.newBuilder().putProperties(property, value)).build(), resp);
    return code(resp);
  }

  private Status.Code query(final GrpcValue param) {
    @SuppressWarnings("unchecked")
    final StreamObserver<ExecuteQueryResponse> resp = mock(StreamObserver.class);
    service.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setQuery("select :x as x")
        .putParameters("x", param).build(), resp);
    return code(resp);
  }

  /** The status the call ended with, or {@code OK} when it answered. */
  private static <T> Status.Code code(final StreamObserver<T> resp) {
    try {
      verify(resp, never()).onNext(any());
    } catch (final AssertionError answered) {
      return Status.Code.OK;
    }
    final org.mockito.ArgumentCaptor<Throwable> error = org.mockito.ArgumentCaptor.forClass(Throwable.class);
    verify(resp).onError(error.capture());
    return ((StatusRuntimeException) error.getValue()).getStatus().getCode();
  }

  @Test
  void textThatIsNoDateIsRefusedByCreateRecordAsInvalidArgument() {
    for (final String type : TEMPORAL_TYPES)
      assertThat(create("p_" + type, text("not a date"))).as("CreateRecord of 'not a date' into %s", type).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void textThatIsNoDateIsRefusedByUpdateRecordAsInvalidArgument() {
    for (final String type : TEMPORAL_TYPES)
      assertThat(update("p_" + type, text("not a date"))).as("UpdateRecord of 'not a date' into %s", type).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aTimestampJavaTimeCannotHoldIsRefusedAsInvalidArgument() {
    assertThat(query(timestamp(Long.MAX_VALUE, "datetime"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(query(timestamp(Long.MIN_VALUE, "date"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(create("p_DATETIME_NANOS", timestamp(Long.MAX_VALUE, "datetime"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aTimestampWhoseMillisecondsOverflowIsRefusedInsteadOfWrappingToAnotherDate() {
    // 9.3e15 seconds is 9.3e18 ms, past Long.MAX_VALUE: it used to wrap around to a date in the past and be stored
    assertThat(create("p_DATETIME", timestamp(9_300_000_000_000_000L, "datetime"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(create("p_DATE", timestamp(9_300_000_000_000_000L, "date"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void validDatesAreStillStored() {
    for (final String type : TEMPORAL_TYPES) {
      assertThat(create("p_" + type, text("2024-01-15T10:20:30Z"))).as("ISO text into %s", type).isEqualTo(Status.Code.OK);
      assertThat(create("p_" + type, timestamp(1705314030L, "datetime"))).as("timestamp into %s", type).isEqualTo(Status.Code.OK);
    }
  }
}
