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

import com.arcadedb.query.sql.executor.Result;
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
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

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
    final Outcome<ExecuteCommandResponse> resp = new Outcome<>();
    service.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setCommand(sql).build(), resp);
    assertThat(resp.error).as(sql).isNull();
  }

  private static GrpcValue bytes(final String content) {
    return GrpcValue.newBuilder().setBytesValue(ByteString.copyFromUtf8(content)).build();
  }

  private static GrpcValue text(final String content) {
    return GrpcValue.newBuilder().setStringValue(content).build();
  }

  private Outcome<CreateRecordResponse> create(final GrpcRecord.Builder record) {
    final Outcome<CreateRecordResponse> resp = new Outcome<>();
    service.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType("StringBytes").setRecord(record).build(), resp);
    return resp;
  }

  private String created(final GrpcRecord.Builder record) {
    final Outcome<CreateRecordResponse> resp = create(record);
    assertThat(resp.error).as("the record is created").isNull();
    assertThat(resp.value).isNotNull();
    return resp.value.getRid();
  }

  private Outcome<UpdateRecordResponse> update(final UpdateRecordRequest.Builder request) {
    final Outcome<UpdateRecordResponse> resp = new Outcome<>();
    service.updateRecord(request.setDatabase(getDatabaseName()).setCredentials(credentials()).build(), resp);
    return resp;
  }

  private String storedText(final String rid) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select s from StringBytes where @rid = " + rid)) {
      return rs.next().getProperty("s");
    }
  }

  private static void assertRefused(final Outcome<?> resp) {
    assertThat(resp.value).as("no answer besides the refusal").isNull();
    assertThat(resp.error).as("the write is refused").isInstanceOf(StatusRuntimeException.class);
    final Status status = ((StatusRuntimeException) resp.error).getStatus();
    assertThat(status.getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(status.getDescription()).as("the refusal names the property and its type").contains("'s'").contains("STRING");
  }

  @Test
  void bytesForAStringPropertyAreRefusedByCreateRecord() {
    assertRefused(create(GrpcRecord.newBuilder().putProperties("s", bytes("hello"))));

    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select count() as c from StringBytes")) {
      assertThat(rs.next().<Long>getProperty("c")).as("nothing was stored").isEqualTo(0L);
    }
  }

  @Test
  void bytesForAStringPropertyAreRefusedByAPartialUpdateRecord() {
    final String rid = created(GrpcRecord.newBuilder().putProperties("s", text("before")));

    assertRefused(update(UpdateRecordRequest.newBuilder().setRid(rid).setPartial(PropertiesUpdate.newBuilder().putProperties("s", bytes("hello")))));

    assertThat(storedText(rid)).as("the value is unchanged").isEqualTo("before");
  }

  @Test
  void bytesForAStringPropertyAreRefusedByAFullUpdateRecord() {
    final String rid = created(GrpcRecord.newBuilder().putProperties("s", text("before")));

    assertRefused(update(UpdateRecordRequest.newBuilder().setRid(rid).setRecord(GrpcRecord.newBuilder().putProperties("s", bytes("hello")))));

    assertThat(storedText(rid)).as("the value is unchanged").isEqualTo("before");
  }

  @Test
  void textForAStringPropertyAndBytesForABinaryPropertyStillWork() {
    final String rid = created(GrpcRecord.newBuilder().putProperties("s", text("hello")).putProperties("b", bytes("hello")));

    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select s, b from StringBytes where @rid = " + rid)) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("s")).isEqualTo("hello");
      assertThat(row.<byte[]>getProperty("b")).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
    }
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
  }
}
