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

import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A date text no date reads, and a {@code timestamp_value} {@code java.time} cannot hold, are mistakes of the caller. The
 * {@code DateTimeException} that refuses them is not an {@link IllegalArgumentException}, so CreateRecord, UpdateRecord and a
 * temporal parameter answered {@code INTERNAL}, as if the server had failed, where HTTP answers the same text 400 and the
 * bulk and stream inserts count the row as failed with the engine's refusal. A date the conversion could not hold was stored
 * as another date instead of refused.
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
    final Outcome<ExecuteCommandResponse> resp = new Outcome<>();
    service.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setCommand(sql).build(), resp);
    assertThat(resp.error).as(sql).isNull();
  }

  private static GrpcValue text(final String value) {
    return GrpcValue.newBuilder().setStringValue(value).build();
  }

  private static GrpcValue timestamp(final long seconds, final String logicalType) {
    return GrpcValue.newBuilder().setTimestampValue(Timestamp.newBuilder().setSeconds(seconds)).setLogicalType(logicalType).build();
  }

  private Outcome<CreateRecordResponse> create(final String property, final GrpcValue value) {
    final Outcome<CreateRecordResponse> resp = new Outcome<>();
    service.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType("TemporalRefusal")
        .setRecord(GrpcRecord.newBuilder().putProperties(property, value)).build(), resp);
    return resp;
  }

  private Outcome<UpdateRecordResponse> update(final String property, final GrpcValue value) {
    final Outcome<CreateRecordResponse> created = create("tag", text("base"));
    assertThat(created.error).as("the record to update is created").isNull();

    final Outcome<UpdateRecordResponse> resp = new Outcome<>();
    service.updateRecord(UpdateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(created.value.getRid())
        .setPartial(PropertiesUpdate.newBuilder().putProperties(property, value)).build(), resp);
    return resp;
  }

  private Outcome<ExecuteQueryResponse> query(final GrpcValue param) {
    final Outcome<ExecuteQueryResponse> resp = new Outcome<>();
    service.executeQuery(ExecuteQueryRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setQuery("select :x as x")
        .putParameters("x", param).build(), resp);
    return resp;
  }

  private LocalDateTime stored(final String property, final Outcome<CreateRecordResponse> created) {
    assertThat(created.error).as("the record is created").isNull();
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql",
        "select " + property + " as v from TemporalRefusal where @rid = " + created.value.getRid())) {
      return rs.next().getProperty("v");
    }
  }

  private long storedRecords() {
    return getServerDatabase(0, getDatabaseName()).countType("TemporalRefusal", false);
  }

  @Test
  void textThatIsNoDateIsRefusedByCreateRecordAsInvalidArgument() {
    for (final String type : TEMPORAL_TYPES)
      assertThat(create("p_" + type, text("not a date")).code()).as("CreateRecord of 'not a date' into %s", type)
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(storedRecords()).as("nothing is stored").isZero();
  }

  @Test
  void textThatIsNoDateIsRefusedByUpdateRecordAsInvalidArgument() {
    for (final String type : TEMPORAL_TYPES)
      assertThat(update("p_" + type, text("not a date")).code()).as("UpdateRecord of 'not a date' into %s", type)
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aTimestampJavaTimeCannotHoldIsRefusedAsInvalidArgument() {
    assertThat(query(timestamp(Long.MAX_VALUE, "datetime")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(query(timestamp(Long.MIN_VALUE, "date")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(create("p_DATETIME_NANOS", timestamp(Long.MAX_VALUE, "datetime")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
  }

  @Test
  void aTimestampWhoseMillisecondsOverflowIsRefusedInsteadOfWrappingToAnotherDate() {
    // 9.3e15 seconds is 9.3e18 ms, past Long.MAX_VALUE: it used to wrap around to a date in the past and be stored
    assertThat(create("p_DATETIME", timestamp(9_300_000_000_000_000L, "datetime")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(create("p_DATE", timestamp(9_300_000_000_000_000L, "date")).code()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(storedRecords()).as("nothing is stored").isZero();
  }

  @Test
  void aTextDatePastWhatNanosecondsHoldIsStoredAsItselfWhereThePropertyHoldsIt() {
    // a count of nanoseconds ends on 2262-04-11: the text was converted through one, so the year 2500 was stored as that day
    final LocalDateTime year2500 = LocalDateTime.of(2500, 1, 1, 0, 0, 0);
    for (final String type : new String[] { "DATETIME_SECOND", "DATETIME_MICROS" })
      assertThat(stored("p_" + type, create("p_" + type, text("2500-01-01T00:00:00Z")))).as("the year 2500 in %s", type).isEqualTo(year2500);
  }

  @Test
  void aTextDateThePropertyCannotHoldIsRefusedInsteadOfStoredAsAnotherDate() {
    assertThat(create("p_DATETIME_NANOS", text("2500-01-01T00:00:00Z")).code()).as("the year 2500 in DATETIME_NANOS")
        .isEqualTo(Status.Code.INVALID_ARGUMENT);
    // past the year 292278994 a count of milliseconds does not fit a long either
    for (final String type : new String[] { "DATE", "DATETIME" })
      assertThat(create("p_" + type, text("+300000000-01-01T00:00:00")).code()).as("the year 300000000 in %s", type)
          .isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(storedRecords()).as("nothing is stored").isZero();
  }

  @Test
  void validDatesAreStillStored() {
    for (final String type : TEMPORAL_TYPES) {
      assertThat(create("p_" + type, text("2024-01-15T10:20:30Z")).code()).as("ISO text into %s", type).isEqualTo(Status.Code.OK);
      assertThat(create("p_" + type, timestamp(1705314030L, "datetime")).code()).as("timestamp into %s", type).isEqualTo(Status.Code.OK);
    }
    final LocalDateTime expected = LocalDateTime.of(2024, 1, 15, 10, 20, 30);
    for (final String type : new String[] { "DATETIME_SECOND", "DATETIME_MICROS", "DATETIME_NANOS" })
      assertThat(stored("p_" + type, create("p_" + type, text("2024-01-15T10:20:30Z")))).as("ISO text read back from %s", type).isEqualTo(expected);
  }

  /** What a unary call answered: the response, or the error it ended with. */
  private static final class Outcome<T> implements StreamObserver<T> {
    private T         value;
    private Throwable error;

    @Override
    public void onNext(final T next) {
      value = next;
    }

    @Override
    public void onError(final Throwable t) {
      error = t;
    }

    @Override
    public void onCompleted() {
      // the response and the error say everything these tests ask
    }

    /** The status the call ended with, or {@code OK} when it answered. */
    private Status.Code code() {
      if (error == null)
        return Status.Code.OK;
      assertThat(error).isInstanceOf(StatusRuntimeException.class);
      return ((StatusRuntimeException) error).getStatus().getCode();
    }
  }
}
