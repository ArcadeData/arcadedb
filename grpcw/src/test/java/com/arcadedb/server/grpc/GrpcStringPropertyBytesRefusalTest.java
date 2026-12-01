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
 * CreateRecord and UpdateRecord stored {@code String.valueOf(byte[])}, the identity hash ({@code "[B@1b2c3d"}), when a
 * {@code bytes_value} was sent for a STRING property: no error, and text that has nothing to do with the bytes. The bulk, stream and
 * parameter paths refuse the same value because the engine cannot convert a byte[] to a STRING.
 */
class GrpcStringPropertyBytesRefusalTest extends BaseGraphServerTest {
  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
    exec("CREATE DOCUMENT TYPE StringBytes IF NOT EXISTS");
    exec("CREATE PROPERTY StringBytes.s IF NOT EXISTS STRING");
    exec("CREATE PROPERTY StringBytes.b IF NOT EXISTS BINARY");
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

  private static GrpcValue bytes(final String content) {
    return GrpcValue.newBuilder().setBytesValue(ByteString.copyFromUtf8(content)).build();
  }

  private String create(final GrpcRecord.Builder record, final boolean expectOk) {
    @SuppressWarnings("unchecked")
    final StreamObserver<CreateRecordResponse> resp = mock(StreamObserver.class);
    service.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType("StringBytes").setRecord(record).build(), resp);
    if (expectOk) {
      final org.mockito.ArgumentCaptor<CreateRecordResponse> created = org.mockito.ArgumentCaptor.forClass(CreateRecordResponse.class);
      verify(resp).onNext(created.capture());
      return created.getValue().getRid();
    }
    verify(resp, never()).onNext(any());
    final org.mockito.ArgumentCaptor<Throwable> error = org.mockito.ArgumentCaptor.forClass(Throwable.class);
    verify(resp).onError(error.capture());
    assertThat(((StatusRuntimeException) error.getValue()).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    return null;
  }

  @Test
  void bytesForAStringPropertyAreRefusedByCreateRecord() {
    create(GrpcRecord.newBuilder().putProperties("s", bytes("hello")), false);

    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select count(*) as c from StringBytes where s is not null")) {
      assertThat(rs.next().<Long>getProperty("c")).as("nothing was stored").isZero();
    }
  }

  @Test
  void bytesForAStringPropertyAreRefusedByUpdateRecord() {
    final String rid = create(GrpcRecord.newBuilder().putProperties("s", GrpcValue.newBuilder().setStringValue("before").build()), true);

    @SuppressWarnings("unchecked")
    final StreamObserver<UpdateRecordResponse> resp = mock(StreamObserver.class);
    service.updateRecord(UpdateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(rid)
        .setPartial(PropertiesUpdate.newBuilder().putProperties("s", bytes("hello"))).build(), resp);

    verify(resp, never()).onNext(any());
    final org.mockito.ArgumentCaptor<Throwable> error = org.mockito.ArgumentCaptor.forClass(Throwable.class);
    verify(resp).onError(error.capture());
    assertThat(((StatusRuntimeException) error.getValue()).getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select s from StringBytes where @rid = " + rid)) {
      assertThat(rs.next().<String>getProperty("s")).as("the value is unchanged").isEqualTo("before");
    }
  }

  @Test
  void textForAStringPropertyAndBytesForABinaryPropertyStillWork() {
    final String rid = create(GrpcRecord.newBuilder().putProperties("s", GrpcValue.newBuilder().setStringValue("hello").build())
        .putProperties("b", bytes("hello")), true);

    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select s, b from StringBytes where @rid = " + rid)) {
      final var row = rs.next();
      assertThat(row.<String>getProperty("s")).isEqualTo("hello");
      assertThat(row.<byte[]>getProperty("b")).isEqualTo("hello".getBytes());
    }
  }
}
