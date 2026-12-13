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
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13181, gRPC side: an {@link OffsetDateTime} bound through the gRPC client travelled as an untagged string, so an
 * undeclared property stored a STRING and a predicate compared a datetime with text. It now binds as the datetime of the same
 * instant and offset, matched in SQL and openCypher as the embedded {@link OffsetDateTime} is.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13181GrpcOffsetDateTimeIT extends BaseGrpcClientServerTest {
  private static final OffsetDateTime ODT = OffsetDateTime.of(2024, 2, 29, 13, 14, 15, 123456789, ZoneOffset.ofHours(2));

  private RemoteGrpcServer   grpcServer;
  private RemoteGrpcDatabase grpc;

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
    grpc.command("sql", "CREATE VERTEX TYPE V13181 IF NOT EXISTS");
    grpc.command("sql", "DELETE FROM V13181");
  }

  @AfterEach
  @Override
  public void endTest() {
    if (grpc != null)
      grpc.close();
    if (grpcServer != null)
      grpcServer.close();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  @Test
  void aParameterOfAnUndeclaredPropertyStoresADatetimeNotAString() {
    final RID rid = grpc.command("sql", "INSERT INTO V13181 SET p = :v", Map.of("v", ODT)).next().getIdentity().get();

    final Result row = grpc.query("sql", "SELECT p.type() AS t, p.asString() AS s FROM " + rid).next();
    assertThat(row.<String>getProperty("t")).isEqualTo("ZONED_DATETIME");
    assertThat(row.<String>getProperty("s")).isEqualTo("2024-02-29T13:14:15.123456789+02:00");
    assertMatchedByTheParameter();
  }

  @Test
  void aSavedVertexStoresADatetimeNotAString() {
    grpc.begin();
    final MutableVertex v = grpc.newVertex("V13181");
    v.set("p", ODT);
    v.save();
    grpc.commit();

    assertThat(grpc.query("sql", "SELECT p.type() AS t FROM V13181").next().<String>getProperty("t")).isEqualTo("ZONED_DATETIME");
    assertMatchedByTheParameter();
  }

  @Test
  void aValueTheEmbeddedApiStoredIsMatchedByTheGrpcParameter() {
    final Database embedded = getServer(0).getDatabaseForOperator(getDatabaseName());
    embedded.transaction(() -> embedded.newVertex("V13181").set("p", ODT).save());
    assertThat(grpc.query("sql", "SELECT p.type() AS t FROM V13181").next().<String>getProperty("t")).isEqualTo("DATETIME");

    // openCypher reads that DATETIME of an undeclared property back as a local datetime, which never equals a zoned datetime
    // (#13827, as in Neo4j 5.26), so the parameter does not match it there. The embedded OffsetDateTime parameter answers the same.
    assertMatchedByTheParameter(0L);
  }

  private void assertMatchedByTheParameter() {
    assertMatchedByTheParameter(1L);
  }

  private void assertMatchedByTheParameter(final long expectedInOpenCypher) {
    assertThat(grpc.query("sql", "SELECT count(*) AS c FROM V13181 WHERE p = :v", Map.of("v", ODT)).next().<Number>getProperty("c")
        .longValue()).as("sql").isEqualTo(1L);
    assertThat(grpc.query("opencypher", "MATCH (n:V13181) WHERE n.p = $v RETURN count(n) AS c", Map.of("v", ODT)).next()
        .<Number>getProperty("c").longValue()).as("opencypher").isEqualTo(expectedInOpenCypher);
  }
}
