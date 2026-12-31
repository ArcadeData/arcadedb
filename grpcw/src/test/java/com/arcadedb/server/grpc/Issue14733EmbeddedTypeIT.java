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
import com.arcadedb.database.Document;
import com.arcadedb.database.EmbeddedDocument;
import com.arcadedb.query.sql.executor.ResultSet;
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14733 (and #13189, the same cause on CreateRecord / UpdateRecord): the gRPC decoders turned an {@code embedded_value} into a
 * plain map of its fields and dropped {@code GrpcEmbedded.type}. A command parameter or a bulk row of type {@code Other} sent for a
 * property declared {@code EMBEDDED OF Emb} was stored as an {@code Emb}, an undeclared property and a list element lost their type,
 * and a property declared {@code EMBEDDED} without an ofType refused the value. The type now travels as the {@code "@type"} entry an
 * HTTP client sends, so the engine builds and checks the embedded document as it does for HTTP.
 */
class Issue14733EmbeddedTypeIT extends BaseGrpcServerTest {
  private static final String TYPE = "Issue14733Doc";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setUp() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE DOCUMENT TYPE Emb");
    database.command("sql", "CREATE DOCUMENT TYPE Other");
    database.command("sql", "CREATE VERTEX TYPE Vx");
    database.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
    database.command("sql", "CREATE PROPERTY " + TYPE + ".c INTEGER");
    database.command("sql", "CREATE PROPERTY " + TYPE + ".e EMBEDDED");
    database.command("sql", "CREATE PROPERTY " + TYPE + ".eo EMBEDDED OF Emb");
    database.command("sql", "CREATE PROPERTY " + TYPE + ".li LIST");
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    stub = ArcadeDbServiceGrpc.newBlockingStub(
        ClientInterceptors.intercept(channel, new GrpcTestAuthInterceptor("root", DEFAULT_PASSWORD_FOR_TESTS, getDatabaseName())));
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void aCommandParameterOfAnIncompatibleTypeIsRefused() {
    assertThatThrownBy(() -> insertWithParameter(1, "eo", embedded("Other"))).isInstanceOf(StatusRuntimeException.class)
        .hasMessageContaining("is not compatible");
    assertThat(count()).isZero();
  }

  @Test
  void aBulkRowOfAnIncompatibleTypeFails() {
    for (final String type : List.of("Other", "Vx", "NoSuchType")) {
      final InsertSummary summary = bulkInsert(1, "eo", embedded(type));
      assertThat(summary.getFailed()).as(type).isEqualTo(1);
      assertThat(summary.getInserted()).as(type).isZero();
    }
    assertThat(count()).isZero();
  }

  @Test
  void aCommandParameterKeepsItsType() {
    insertWithParameter(1, "e", embedded("Emb"));
    insertWithParameter(2, "u", embedded("Emb"));
    assertEmbeddedOfType(stored(1, "e"), "Emb");
    assertEmbeddedOfType(stored(2, "u"), "Emb");
  }

  @Test
  void aBulkRowKeepsItsType() {
    assertThat(bulkInsert(1, "e", embedded("Emb")).getInserted()).isEqualTo(1);
    assertThat(bulkInsert(2, "u", embedded("Emb")).getInserted()).isEqualTo(1);
    assertEmbeddedOfType(stored(1, "e"), "Emb");
    assertEmbeddedOfType(stored(2, "u"), "Emb");
  }

  @Test
  void createRecordKeepsTheTypeOfAnUndeclaredProperty() {
    // Issue #13189
    stub.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setType(TYPE)
        .setRecord(GrpcRecord.newBuilder().setType(TYPE).putProperties("c", int64(1)).putProperties("u", embedded("Emb"))).build());
    assertEmbeddedOfType(stored(1, "u"), "Emb");
  }

  @Test
  void aListElementKeepsItsTypeAsTheEngineDoesForTheSameMap() {
    final GrpcValue list = GrpcValue.newBuilder().setListValue(GrpcList.newBuilder().addValues(embedded("Emb"))).build();
    insertWithParameter(1, "li", list);
    assertThat(bulkInsert(2, "li", list).getInserted()).isEqualTo(1);
    // the map an HTTP client sends for the same element
    getServerDatabase(0, getDatabaseName()).command("sql", "INSERT INTO " + TYPE + " SET c = 3, li = [{'@type': 'Emb', 'i': 1}]");

    final String expected = typeOfFirstElement(3);
    assertThat(expected).isEqualTo("Emb");
    assertThat(typeOfFirstElement(1)).isEqualTo(expected);
    assertThat(typeOfFirstElement(2)).isEqualTo(expected);
  }

  private void insertWithParameter(final int c, final String property, final GrpcValue value) {
    stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setCommand("INSERT INTO " + TYPE + " SET c = " + c + ", " + property + " = :v").putParameters("v", value).build());
  }

  private InsertSummary bulkInsert(final int c, final String property, final GrpcValue value) {
    return stub.bulkInsert(BulkInsertRequest.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(TYPE).setCredentials(credentials()))
        .addRows(GrpcRecord.newBuilder().putProperties("c", int64(c)).putProperties(property, value)).build());
  }

  private Object stored(final int c, final String property) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT FROM " + TYPE + " WHERE c = ?", c)) {
      return rs.next().toElement().get(property);
    }
  }

  private String typeOfFirstElement(final int c) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql",
        "SELECT li[0].@type AS t FROM " + TYPE + " WHERE c = ?", c)) {
      return rs.next().getProperty("t");
    }
  }

  private static void assertEmbeddedOfType(final Object value, final String type) {
    assertThat(value).isInstanceOf(EmbeddedDocument.class);
    assertThat(((Document) value).getTypeName()).isEqualTo(type);
    assertThat(((Document) value).getInteger("i")).isEqualTo(1);
  }

  private long count() {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT count(*) AS n FROM " + TYPE)) {
      return rs.next().<Number>getProperty("n").longValue();
    }
  }

  private static GrpcValue embedded(final String type) {
    return GrpcValue.newBuilder().setEmbeddedValue(GrpcEmbedded.newBuilder().setType(type).putFields("i", int64(1))).build();
  }

  private static GrpcValue int64(final long value) {
    return GrpcValue.newBuilder().setInt64Value(value).build();
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }
}
