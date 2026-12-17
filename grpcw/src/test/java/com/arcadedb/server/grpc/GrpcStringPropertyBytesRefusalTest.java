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

  private static GrpcValue list(final GrpcValue... values) {
    final GrpcList.Builder list = GrpcList.newBuilder();
    for (final GrpcValue v : values)
      list.addValues(v);
    return GrpcValue.newBuilder().setListValue(list).build();
  }

  private static GrpcValue map(final String key, final GrpcValue value) {
    return GrpcValue.newBuilder().setMapValue(GrpcMap.newBuilder().putEntries(key, value)).build();
  }

  private static GrpcValue embedded(final String key, final GrpcValue value) {
    return GrpcValue.newBuilder().setEmbeddedValue(GrpcEmbedded.newBuilder().putFields(key, value)).build();
  }

  /**
   * Issue #14919: a list_value, map_value or embedded_value holding a bytes_value was turned into text by the service itself, which
   * embedded the array's identity hash ("[[B@7885776b]"). The engine applies the rule of the top-level bytes_value to it instead.
   */
  @Test
  void bytesNestedInAListOrAMapForAStringPropertyAreRefusedByCreateRecord() {
    assertRefused(create(GrpcRecord.newBuilder().putProperties("s", list(bytes("hello")))));
    assertRefused(create(GrpcRecord.newBuilder().putProperties("s", map("a", bytes("hello")))));
    assertRefused(create(GrpcRecord.newBuilder().putProperties("s", embedded("a", bytes("hello")))));
    assertRefused(create(GrpcRecord.newBuilder().putProperties("s", list(list(bytes("hello"))))));

    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "select count() as c from StringBytes")) {
      assertThat(rs.next().<Long>getProperty("c")).as("nothing was stored").isEqualTo(0L);
    }
  }

  @Test
  void bytesNestedInAListForAStringPropertyAreRefusedByUpdateRecord() {
    final String rid = created(GrpcRecord.newBuilder().putProperties("s", text("before")));

    assertRefused(update(UpdateRecordRequest.newBuilder().setRid(rid).setPartial(PropertiesUpdate.newBuilder().putProperties("s", list(bytes("hello"))))));
    assertRefused(update(UpdateRecordRequest.newBuilder().setRid(rid).setRecord(GrpcRecord.newBuilder().putProperties("s", map("a", bytes("hello"))))));

    assertThat(storedText(rid)).as("the value is unchanged").isEqualTo("before");
  }

  @Test
  void aListOrAMapWithoutBytesForAStringPropertyKeepsItsText() {
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", list(text("a"), text("b")))))).isEqualTo("[a, b]");
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", map("a", text("b")))))).isEqualTo("{a=b}");
  }

  /**
   * A float_array_value or double_array_value nested in a list_value or map_value is the text of its content, as the top-level one
   * is: the gRPC STRING rule does not depend on the array's element width or on its depth.
   */
  @Test
  void aPackedFloatOrDoubleArrayNestedInAListOrAMapForAStringPropertyIsTheTextOfItsContent() {
    final GrpcValue floats = GrpcPackedArrays.encode(new float[] { 1.1f, 2.0f });
    final GrpcValue doubles = GrpcPackedArrays.encode(new double[] { 1.5, 2.0 });

    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", floats)))).isEqualTo("[1.1, 2.0]");
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", list(floats))))).isEqualTo("[[1.1, 2.0]]");
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", list(list(floats)))))).isEqualTo("[[[1.1, 2.0]]]");
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", map("a", floats))))).isEqualTo("{a=[1.1, 2.0]}");
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", embedded("a", floats))))).isEqualTo("{a=[1.1, 2.0]}");
    assertThat(storedText(created(GrpcRecord.newBuilder().putProperties("s", list(doubles))))).isEqualTo("[[1.5, 2.0]]");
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
