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
import io.grpc.ClientInterceptors;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14735: CreateRecord and UpdateRecord refused a {@code float_value} for a DECIMAL property ("Cannot convert a gRPC value of
 * kind FLOAT_VALUE to type DECIMAL"), while they accepted a double, an integer or text, and BulkInsert stored the same value. They
 * now store what BulkInsert stores.
 */
class Issue14735DecimalFloatValueIT extends BaseGrpcServerTest {
  private static final String TYPE = "Issue14735Dec";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setUp() {
    getServerDatabase(0, getDatabaseName()).command("sql", "CREATE DOCUMENT TYPE " + TYPE);
    getServerDatabase(0, getDatabaseName()).command("sql", "CREATE PROPERTY " + TYPE + ".de DECIMAL");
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
  void createAndUpdateStoreAFloatAsBulkInsertDoes() {
    // 0.1f tells the conversions apart: its double widening is 0.10000000149011612
    final GrpcValue value = GrpcValue.newBuilder().setFloatValue(0.1f).build();

    final InsertSummary bulk = stub.bulkInsert(BulkInsertRequest.newBuilder()
        .setOptions(InsertOptions.newBuilder().setDatabase(getDatabaseName()).setTargetClass(TYPE).setCredentials(credentials()))
        .addRows(GrpcRecord.newBuilder().putProperties("de", value)).build());
    assertThat(bulk.getInserted()).isEqualTo(1);
    final BigDecimal expected;
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT de FROM " + TYPE)) {
      expected = rs.next().getProperty("de");
    }
    assertThat(expected).isEqualByComparingTo("0.1");

    final String rid = stub.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setType(TYPE).setRecord(GrpcRecord.newBuilder().setType(TYPE).putProperties("de", value)).build()).getRid();
    assertThat(stored(rid)).isEqualTo(expected);

    final String updated = stub.createRecord(CreateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setType(TYPE).setRecord(GrpcRecord.newBuilder().setType(TYPE).putProperties("de", GrpcValue.newBuilder().setInt32Value(1).build()))
        .build()).getRid();
    assertThat(stub.updateRecord(UpdateRecordRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials()).setRid(updated)
        .setPartial(PropertiesUpdate.newBuilder().putProperties("de", value)).build()).getUpdated()).isTrue();
    assertThat(stored(updated)).isEqualTo(expected);
  }

  private BigDecimal stored(final String rid) {
    final Database database = getServerDatabase(0, getDatabaseName());
    return (BigDecimal) database.lookupByRID(database.newRID(rid), true).asDocument().get("de");
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }
}
