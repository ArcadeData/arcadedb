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

import com.arcadedb.graph.Edge;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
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
 * An edge row of {@code BulkInsert} / {@code InsertStream} names its endpoints in the {@code out} and {@code in} columns. They
 * were passed on to {@code newEdge()} as properties as well, so every edge a load wrote carried two extra STRING properties, a copy
 * of {@code @out} and {@code @in}, which no edge created with SQL or with {@code CreateRecord} has.
 */
class GrpcEdgeInsertEndpointPropertiesTest extends BaseGraphServerTest {
  private ArcadeDbGrpcService service;

  @BeforeEach
  void setupService() {
    final String databasePath = getServer(0).getRootPath() + File.separator + "databases";
    service = new ArcadeDbGrpcService(databasePath, getServer(0), 0L, 0L, 0L);
    exec("CREATE VERTEX TYPE EdgeEndpointV IF NOT EXISTS");
    exec("CREATE EDGE TYPE EdgeEndpointE IF NOT EXISTS");
    exec("CREATE EDGE TYPE EdgeEndpointLight IF NOT EXISTS LIGHTWEIGHT");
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

  private String vertex(final String name) {
    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).command("sql", "INSERT INTO EdgeEndpointV SET name = ?", name)) {
      return rs.next().getIdentity().get().toString();
    }
  }

  private static GrpcValue text(final String value) {
    return GrpcValue.newBuilder().setStringValue(value).build();
  }

  @Test
  void anEdgeInsertedByBulkInsertCarriesOnlyItsOwnProperties() {
    final String from = vertex("a");
    final String to = vertex("b");

    @SuppressWarnings("unchecked")
    final StreamObserver<InsertSummary> resp = mock(StreamObserver.class);
    service.bulkInsert(BulkInsertRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setOptions(InsertOptions.newBuilder().setTargetClass("EdgeEndpointE").setDatabase(getDatabaseName()).setCredentials(credentials()))
        .addRows(GrpcRecord.newBuilder().putProperties("out", text(from)).putProperties("in", text(to)).putProperties("w", text("5"))).build(), resp);

    verify(resp, never()).onError(any());
    final org.mockito.ArgumentCaptor<InsertSummary> summary = org.mockito.ArgumentCaptor.forClass(InsertSummary.class);
    verify(resp).onNext(summary.capture());
    assertThat(summary.getValue().getInserted()).isEqualTo(1);

    try (final ResultSet rs = getServerDatabase(0, getDatabaseName()).query("sql", "SELECT FROM EdgeEndpointE")) {
      final Result row = rs.next();
      final Edge edge = row.getEdge().get();
      assertThat(edge.getOut().toString()).isEqualTo(from);
      assertThat(edge.getIn().toString()).isEqualTo(to);
      assertThat(edge.getPropertyNames()).as("the endpoints are the edge's own, not properties").containsExactly("w");
    }
  }

  @Test
  void aLightweightEdgeTypeCanBeLoadedBecauseItsRowsCarryNoProperty() {
    final String from = vertex("a");
    final String to = vertex("b");

    @SuppressWarnings("unchecked")
    final StreamObserver<InsertSummary> resp = mock(StreamObserver.class);
    service.bulkInsert(BulkInsertRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setOptions(InsertOptions.newBuilder().setTargetClass("EdgeEndpointLight").setDatabase(getDatabaseName()).setCredentials(credentials()))
        .addRows(GrpcRecord.newBuilder().putProperties("out", text(from)).putProperties("in", text(to))).build(), resp);

    verify(resp, never()).onError(any());
    final org.mockito.ArgumentCaptor<InsertSummary> summary = org.mockito.ArgumentCaptor.forClass(InsertSummary.class);
    verify(resp).onNext(summary.capture());
    assertThat(summary.getValue().getFailed()).as("%s", summary.getValue().getErrorsList()).isZero();
    assertThat(summary.getValue().getInserted()).isEqualTo(1);
  }
}
