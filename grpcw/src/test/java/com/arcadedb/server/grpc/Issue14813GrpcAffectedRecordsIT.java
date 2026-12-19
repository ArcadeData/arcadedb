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
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14813: {@code ExecuteCommandResponse.affected_records} added up every numeric column of every row that was not a
 * record, so a SQL write returning a projection reported the sum of the user's values (108, 0 or -20 for four updated
 * records) instead of how many records it wrote. A row counts one record; the only row whose number is the count is the
 * {@code {count: N}} row a plain UPDATE or DELETE answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public class Issue14813GrpcAffectedRecordsIT extends BaseGrpcServerTest {
  private static final String VERTEX = "V14813";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void fourVerticesAndAStub() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE " + VERTEX);
    database.transaction(() -> database.command("sql", "INSERT INTO " + VERTEX + " (k, v) VALUES (1, 10), (2, 20), (3, 30), (4, 40)"));

    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Metadata headers = new Metadata();
    headers.put(Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER), "root");
    headers.put(Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER), DEFAULT_PASSWORD_FOR_TESTS);
    headers.put(Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER), getDatabaseName());
    stub = ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));
  }

  @AfterEach
  void closeChannel() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  void updateWithoutReturnReportsTheRecordsItUpdated() {
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "UPDATE " + VERTEX + " SET v = v + 1", returnRows)).as("returnRows=" + returnRows).isEqualTo(4L);
  }

  @Test
  void updateWithoutMatchReportsZero() {
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "UPDATE " + VERTEX + " SET v = 1 WHERE k = 99", returnRows)).as("returnRows=" + returnRows).isZero();
  }

  @Test
  void deleteWithoutReturnReportsTheRecordsItDeleted() {
    assertThat(affected("sql", "DELETE FROM " + VERTEX + " WHERE k = 1", true)).isEqualTo(1L);
    assertThat(affected("sql", "DELETE FROM " + VERTEX + " WHERE k = 2", false)).isEqualTo(1L);
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "DELETE FROM " + VERTEX + " WHERE k = 99", returnRows)).as("returnRows=" + returnRows).isZero();
    assertThat(affected("sql", "DELETE FROM " + VERTEX, true)).isEqualTo(2L);
  }

  @Test
  void updateReturningAProjectionReportsTheRecordsNotTheSumOfTheirValues() {
    // the sum of the four values after the update is 104 (11 + 21 + 31 + 41)
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "UPDATE " + VERTEX + " SET v = v + 1 RETURN AFTER v", returnRows)).as("returnRows=" + returnRows)
          .isEqualTo(4L);
  }

  @Test
  void updateReturningZeroValuesDoesNotReportZero() {
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "UPDATE " + VERTEX + " SET v = 0 RETURN AFTER v", returnRows)).as("returnRows=" + returnRows)
          .isEqualTo(4L);
  }

  @Test
  void updateReturningNegativeValuesDoesNotReportANegativeCount() {
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "UPDATE " + VERTEX + " SET v = -5 RETURN AFTER v", returnRows)).as("returnRows=" + returnRows)
          .isEqualTo(4L);
  }

  @Test
  void updateReturningTheRidAndAColumnReportsTheRecords() {
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "UPDATE " + VERTEX + " SET v = 1 RETURN AFTER @rid, k", returnRows)).as("returnRows=" + returnRows)
          .isEqualTo(4L);
  }

  @Test
  void insertReturningAnExpressionReportsOneRecord() {
    // the expression is 500
    assertThat(affected("sql", "INSERT INTO " + VERTEX + " SET k = 5 RETURN k * 100 AS z", true)).isEqualTo(1L);
    assertThat(affected("sql", "INSERT INTO " + VERTEX + " SET k = 6 RETURN k * 100 AS z", false)).isEqualTo(1L);
  }

  @Test
  void insertWithoutReturnReportsOneRecord() {
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("sql", "INSERT INTO " + VERTEX + " SET k = 5, v = 50", returnRows)).as("returnRows=" + returnRows)
          .isEqualTo(1L);
  }

  @Test
  void cypherWriteReturningAProjectionReportsTheRows() {
    // the sum of the k values is 10
    for (final boolean returnRows : new boolean[] { true, false })
      assertThat(affected("opencypher", "MATCH (n:" + VERTEX + ") SET n.v = 2 RETURN n.k AS k", returnRows)).as("returnRows=" + returnRows)
          .isEqualTo(4L);
  }

  private long affected(final String language, final String command, final boolean returnRows) {
    return stub.executeCommand(ExecuteCommandRequest.newBuilder()
        .setDatabase(getDatabaseName())
        .setLanguage(language)
        .setCommand(command)
        .setReturnRows(returnRows)
        .build()).getAffectedRecords();
  }
}
