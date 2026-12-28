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
package com.arcadedb.remote.grpc;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.remote.RemoteDatabase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15107: a record nested in a map travels over gRPC as JSON text, and the client rounded its DECIMAL to a double
 * (12345678901234567890.123456789 came back as 1.2345678901234567E19) while the HTTP client answered the exact BigDecimal.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15107GrpcNestedRecordDecimalIT extends BaseGrpcClientServerTest {
  private static final String     TYPE   = "Price15107";
  private static final BigDecimal STORED = new BigDecimal("12345678901234567890.123456789");

  private RemoteGrpcServer   grpcServer;
  private RemoteGrpcDatabase grpc;
  private RemoteDatabase     http;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GRPC:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void open() {
    grpcServer = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, true, List.of());
    grpc = new RemoteGrpcDatabase(grpcServer, "localhost", getServerGrpcPort(), getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS);
    http = new RemoteDatabase("localhost", getServerHttpPort(), getDatabaseName(), "root", DEFAULT_PASSWORD_FOR_TESTS);
    grpc.command("sql", "CREATE VERTEX TYPE `" + TYPE + "` IF NOT EXISTS");
    grpc.command("sql", "CREATE PROPERTY `" + TYPE + "`.d IF NOT EXISTS DECIMAL");
    grpc.command("sql", "DELETE FROM `" + TYPE + "`");
    grpc.command("sql", "INSERT INTO `" + TYPE + "` SET d = " + STORED.toPlainString() + ", n = 7, f = 1.5");
  }

  @AfterEach
  @Override
  public void endTest() {
    // the resources close in reverse order and the fixture is torn down whatever happens
    try (final RemoteGrpcServer server = grpcServer; final RemoteGrpcDatabase database = grpc; final RemoteDatabase remote = http) {
      // closed on exit
    } finally {
      GlobalConfiguration.SERVER_PLUGINS.setValue("");
      super.endTest();
    }
  }

  @Test
  void theDecimalOfAVertexInsideAMapKeepsEveryDigitInSql() {
    final String sql = "SELECT {'node': @this} AS m FROM `" + TYPE + "`";
    assertThat(nestedProperty(http, "sql", sql, "m", "d")).as("HTTP").isEqualTo(STORED);
    assertThat(nestedProperty(grpc, "sql", sql, "m", "d")).as("gRPC").isEqualTo(STORED);
  }

  @Test
  void theDecimalOfANodeInsideAMapKeepsEveryDigitInCypher() {
    final String cypher = "MATCH (n:" + TYPE + ") RETURN {node: n} AS m";
    assertThat(nestedProperty(http, "opencypher", cypher, "m", "d")).as("HTTP").isEqualTo(STORED);
    assertThat(nestedProperty(grpc, "opencypher", cypher, "m", "d")).as("gRPC").isEqualTo(STORED);
  }

  @Test
  void theOtherNumbersOfTheNestedRecordKeepTheirValue() {
    final String sql = "SELECT {'node': @this} AS m FROM `" + TYPE + "`";
    assertThat(((Number) nestedProperty(grpc, "sql", sql, "m", "n")).longValue()).isEqualTo(7L);
    assertThat(nestedProperty(grpc, "sql", sql, "m", "f")).isEqualTo(1.5D);
  }

  private static Object nestedProperty(final RemoteDatabase database, final String language, final String query, final String column,
      final String property) {
    try (final ResultSet rs = database.query(language, query)) {
      assertThat(rs.hasNext()).isTrue();
      final Object node = ((Map<?, ?>) rs.next().getProperty(column)).get("node");
      return node instanceof Map<?, ?> map ? map.get(property) : ((Document) node).get(property);
    }
  }
}
